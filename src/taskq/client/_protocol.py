"""Structural type for the client operations application code depends on.

:class:`TaskQClient` is the injection seam for services that enqueue, query,
schedule, or inspect jobs without owning a client's lifecycle. It is satisfied
identically by :class:`~taskq.client.TaskQ` (production) and
:class:`~taskq.client.JobsClient` over an
:class:`~taskq.testing.in_memory.InMemoryBackend` (unit tests), so a service
can annotate ``client: TaskQClient`` and take either.

The protocol is deliberately structural and *not* ``@runtime_checkable``:
``isinstance`` on a runtime-checkable protocol only tests attribute presence,
never signatures, so it would certify a wrong-shaped object. Static checkers
verify the full surface instead.

The protocol is the shared :class:`~taskq.client.TaskQ` /
:class:`~taskq.client.JobsClient` operation surface minus ``backend``,
``close``, and ``redis_client``. Lifecycle and ``TaskQ``-only operations
(``open``, ``pg_pool``, ``stream``, ``progress_stream``, ``watch_events``,
``retry_job``, ``actors``, ...) are also absent because a service taking a
``TaskQClient`` does not own lifecycle or low-level transport handles.
Individual operations still carry their backend contracts (for example,
:meth:`~TaskQClient.list_workers` raises :class:`NotImplementedError` on
:class:`~taskq.testing.in_memory.InMemoryBackend`).
"""

from __future__ import annotations

import builtins  # Why: the ``list()`` operation below would otherwise shadow the builtin in annotation scope.
from collections.abc import Awaitable, Callable, Collection, Iterable, Sequence
from datetime import datetime, timedelta
from typing import Any, Protocol, overload
from uuid import UUID

from pydantic import BaseModel, TypeAdapter

from taskq._decisions import DecisionPage, Page
from taskq.actor import ActorRef
from taskq.backend._protocol import (
    BatchFilter,
    BatchLookup,
    BatchRow,
    ConnLike,
    CronOverlap,
    CronScheduleOwner,
    DstStrategy,
    IdempotencyKey,
    IdentityKey,
    JobFilter,
    JobId,
    JobPage,
    JobRow,
    QueueName,
    ScheduleConvergenceResult,
    ScheduleDisabledBy,
    ScheduleRecord,
)
from taskq.batch import BatchHandle, BatchSummary, EnqueueItem
from taskq.batch_policy import BatchFailurePolicy
from taskq.client._handle import JobHandle
from taskq.constants import (
    DEAD_LETTER_DEPTH_SAMPLE_CAP,
    DEFAULT_CHUNK_SIZE,
    DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
)
from taskq.cron import CronScheduleSpec, PayloadFactoryCallable, ScheduleHandle
from taskq.dlq import (
    DeadLetterEntry,
    DeadLetterFilter,
    DeadLetterPage,
    DeadLetterSummary,
    DiscardBatchResult,
    RedriveBatchResult,
    RedriveOutcome,
)
from taskq.inspection import (
    DEFAULT_CHILD_LIMIT,
    DEFAULT_DECISION_LIMIT,
    DEFAULT_MAX_ANCESTOR_DEPTH,
    DEFAULT_MAX_DEPTH,
    DEFAULT_MAX_NODES,
    JobTreeView,
    LineageNode,
)
from taskq.types import (
    BackpressureSnapshot,
    BulkCancelResult,
    CancelResult,
    QueueSummary,
    WorkerFleetSummary,
)

__all__ = ["TaskQClient"]


class TaskQClient(Protocol):
    """The job and schedule operations shared by ``TaskQ`` and ``JobsClient``.

    Annotate injected clients with this protocol rather than a concrete
    client, so application services accept both a production
    :class:`~taskq.client.TaskQ` and a
    :class:`~taskq.client.JobsClient` over an in-memory backend.
    """

    @property
    def redis_configured(self) -> bool:
        """Whether a Redis client is configured (a configuration predicate, not a
        reachability probe — use :meth:`ping_redis` for that)."""
        ...

    async def enqueue[P: BaseModel, R: BaseModel | None](
        self,
        ref: ActorRef[P, R],
        payload: P,
        *,
        queue: QueueName | None = None,
        durable: bool = True,
        allow_unregistered: bool = False,
        scheduled_at: datetime | None = None,
        priority: int | None = None,
        schedule_to_close: datetime | None = None,
        start_to_close: timedelta | None = None,
        heartbeat_timeout: timedelta | None = None,
        identity_key: IdentityKey | None = None,
        fairness_key: str | None = None,
        idempotency_key: IdempotencyKey | None = None,
        idempotency_scope: str | None = None,
        trace_id: str | None = None,
        span_id: str | None = None,
        metadata: dict[str, object] | None = None,
        tags: builtins.list[str] | None = None,
        connection: ConnLike | None = None,
        acquire_timeout: float | None = None,
    ) -> JobHandle[R]:
        """Enqueue one job and return a typed handle for its result."""
        ...

    async def resolve_actor_queue(self, ref: ActorRef[Any, Any]) -> str:
        """Resolve *ref*'s stored queue strictly, failing closed when unavailable."""
        ...

    async def enqueue_batch[R: BaseModel | None](
        self,
        items: Sequence[EnqueueItem[R]],
        *,
        batch_id: UUID | None = None,
        connection: ConnLike | None = None,
        failure_policy: BatchFailurePolicy | None = None,
        finalizer: EnqueueItem[Any] | None = None,
    ) -> BatchHandle[R]:
        """Enqueue a sequence of jobs as one batch."""
        ...

    async def enqueue_batch_fast(
        self,
        items: builtins.list[EnqueueItem[Any]],
        *,
        batch_id: UUID | None = None,
        connection: ConnLike | None = None,
    ) -> int:
        """Bulk-import jobs and return the row count."""
        ...

    async def enqueue_batch_streaming[R: BaseModel | None](
        self,
        items: Iterable[EnqueueItem[R]],
        *,
        batch_id: UUID | None = None,
        connection: ConnLike | None = None,
        failure_policy: BatchFailurePolicy | None = None,
        finalizer: EnqueueItem[Any] | None = None,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
    ) -> BatchHandle[R]:
        """Enqueue any iterable of jobs in bounded chunks."""
        ...

    async def get_row(self, job_id: JobId) -> JobRow | None:
        """Fetch a job's raw row, ``None`` when it is in neither retained tier.

        Reads hot ``jobs`` first, then ``jobs_archive``; an archive hit
        is stamped ``archived=True``.
        """
        ...

    async def get[R: BaseModel | None](
        self,
        job_id: JobId,
        *,
        result_adapter: TypeAdapter[R] | None = None,
    ) -> JobHandle[R] | None:
        """Fetch a job as a typed result handle, ``None`` when it is in neither retained tier.

        Reads hot ``jobs`` first, then ``jobs_archive``; an archive hit
        is stamped ``archived=True``.
        """
        ...

    async def list(self, filter: JobFilter) -> JobPage:
        """Page jobs matching *filter*."""
        ...

    async def get_job_tree(
        self,
        job_id: JobId | UUID | str,
        *,
        max_ancestor_depth: int = DEFAULT_MAX_ANCESTOR_DEPTH,
        max_depth: int = DEFAULT_MAX_DEPTH,
        max_nodes: int = DEFAULT_MAX_NODES,
    ) -> JobTreeView | None:
        """Return a bounded lineage tree for a job."""
        ...

    async def list_children(
        self,
        job_id: JobId | UUID | str,
        *,
        cursor: str | UUID | None = None,
        limit: int = DEFAULT_CHILD_LIMIT,
    ) -> Page[LineageNode]:
        """Page direct child jobs."""
        ...

    async def list_decisions(
        self,
        job_id: JobId | UUID | str,
        *,
        cursor: str | None = None,
        limit: int = DEFAULT_DECISION_LIMIT,
    ) -> DecisionPage:
        """Page recorded decisions for a job."""
        ...

    async def cancel(self, job_id: JobId, reason: str | None = None) -> CancelResult:
        """Request cancellation of one job."""
        ...

    async def cancel_where(
        self,
        filter: JobFilter,
        reason: str | None = None,
        *,
        allow_empty_filter: bool = False,
    ) -> BulkCancelResult:
        """Cancel every job matching *filter*."""
        ...

    async def backpressure(
        self,
        queues: Sequence[str],
        *,
        parent_id: JobId | None = None,
    ) -> BackpressureSnapshot:
        """Read the submit path's backpressure state for *queues*."""
        ...

    async def get_batch(self, batch_id: UUID) -> BatchRow | None:
        """Fetch the current batch row, ``None`` when no current row exists.

        Plain batches (no ``failure_policy`` or ``finalizer``) never
        write a row and pruning deletes completed rows, so ``None``
        does not prove the batch never existed.
        """
        ...

    async def lookup_batch(
        self,
        batch_id: UUID,
        *,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the timeout is part of the client contract, forwarded to the backend's bounded read.
    ) -> BatchLookup:
        """Report what retained evidence exists for *batch_id*."""
        ...

    async def list_batches(self, filter: BatchFilter) -> builtins.list[BatchSummary]:
        """List batches matching *filter*."""
        ...

    @overload
    async def create_schedule[P: BaseModel, R: BaseModel | None](
        self,
        actor: ActorRef[P, R],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: None = None,
        static_payload: P | dict[str, object],
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> ScheduleHandle:
        """Create a cron schedule."""
        ...

    @overload
    async def create_schedule[P: BaseModel, R: BaseModel | None](
        self,
        actor: ActorRef[P, R],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: str | Callable[[], P | Awaitable[P]],
        static_payload: None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> ScheduleHandle:
        """Create a cron schedule whose payload comes from a factory."""
        ...

    @overload
    async def create_schedule[P: BaseModel, R: BaseModel | None](
        self,
        actor: ActorRef[P, R],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: None = None,
        static_payload: None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> ScheduleHandle:
        """Create a payload-less cron schedule for a typed actor."""
        ...

    @overload
    async def create_schedule(
        self,
        actor: str | ActorRef[Any, Any],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: str | None = None,
        static_payload: dict[str, object] | None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> ScheduleHandle:
        """Accept the legacy union-typed actor and optional payload arguments."""
        ...

    @overload
    async def create_schedule(
        self,
        actor: str,
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: str | PayloadFactoryCallable | None = None,
        static_payload: BaseModel | dict[str, object] | None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> ScheduleHandle:
        """Create a cron schedule for an actor named as a string."""
        ...

    async def create_schedule(
        self,
        actor: str | ActorRef[Any, Any],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: str | PayloadFactoryCallable | None = None,
        static_payload: BaseModel | dict[str, object] | None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> ScheduleHandle:
        """Create a cron schedule.

        ``overlap`` is the schedule's active-job suppression mode: ``"allow"``
        (default) enqueues every due fire, ``"skip"`` suppresses a due fire
        while a job stamped with this schedule's id is ``pending``,
        ``scheduled``, or ``running``. Raises :class:`ValueError` for invalid
        schedule definition fields.
        """
        ...

    @overload
    async def converge_schedule[P: BaseModel, R: BaseModel | None](
        self,
        actor: ActorRef[P, R],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: None = None,
        static_payload: P | dict[str, object],
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> ScheduleConvergenceResult:
        """Create a schedule or converge an existing one to this definition."""
        ...

    @overload
    async def converge_schedule[P: BaseModel, R: BaseModel | None](
        self,
        actor: ActorRef[P, R],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: str | Callable[[], P | Awaitable[P]],
        static_payload: None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> ScheduleConvergenceResult:
        """Converge a schedule whose payload comes from a factory."""
        ...

    @overload
    async def converge_schedule[P: BaseModel, R: BaseModel | None](
        self,
        actor: ActorRef[P, R],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: None = None,
        static_payload: None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> ScheduleConvergenceResult:
        """Converge a payload-less schedule for a typed actor."""
        ...

    @overload
    async def converge_schedule(
        self,
        actor: str | ActorRef[Any, Any],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: str | None = None,
        static_payload: dict[str, object] | None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> ScheduleConvergenceResult:
        """Accept the legacy union-typed actor and optional payload arguments."""
        ...

    @overload
    async def converge_schedule(
        self,
        actor: str,
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: str | PayloadFactoryCallable | None = None,
        static_payload: BaseModel | dict[str, object] | None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> ScheduleConvergenceResult:
        """Converge a schedule for an actor named as a string."""
        ...

    async def converge_schedule(
        self,
        actor: str | ActorRef[Any, Any],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: str | PayloadFactoryCallable | None = None,
        static_payload: BaseModel | dict[str, object] | None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> ScheduleConvergenceResult:
        """Create a schedule or converge an existing one to this definition.

        On conflict updates the definition columns (including ``overlap``) and
        recomputes ``next_fire_at`` only when ``cron_expr``, ``timezone``, or
        ``dst_strategy`` changed; changing ``overlap`` never recomputes timing.
        """
        ...

    async def list_schedules(
        self,
        *,
        actor: str | ActorRef[Any, Any] | None = None,
        enabled: bool | None = None,
        disabled_by: ScheduleDisabledBy | None = None,
        limit: int | None = None,
        cursor: UUID | str | None = None,
    ) -> builtins.list[ScheduleRecord]:
        """List cron schedules in deterministic ``id ASC`` keyset order.

        Filters compose with literal ``AND``: *actor* matches the actor name
        exactly (an :class:`~taskq.actor.ActorRef` is stored as its name, and
        ``""`` is a legal actor), *enabled* matches the stored flag, and
        *disabled_by* (a :data:`~taskq.ScheduleDisabledBy`) matches the
        provenance (``"auto"`` or ``"operator"``); ``None`` leaves that filter
        unfiltered rather than selecting ``IS NULL`` rows.

        *limit* caps the page (``1..10_000``); ``None`` preserves the unbounded
        read. *cursor* is an exclusive ``id > cursor`` keyset bound given as a
        :class:`~uuid.UUID` or canonical lowercase hyphenated UUID string.
        Callers advance with ``cursor=page[-1].id`` and stop on a short page
        (``len(page) < limit``); an exact multiple costs one trailing empty
        probe, and a cursor-only call returns the unbounded suffix.

        Arguments are validated eagerly before any storage is touched:
        wrong-typed *actor*, *enabled*, *disabled_by*, or *cursor* raise
        :class:`TypeError`; a NUL in *actor*, an unknown *disabled_by*, an
        invalid *limit* (``bool``, non-``int``, below ``1``, or above
        ``10_000``), or a malformed or non-canonical *cursor*
        (``InvalidQueryError``) raise :class:`ValueError`.
        """
        ...

    async def get_schedule_by_name[P: BaseModel, R: BaseModel | None](
        self,
        actor: str | ActorRef[P, R],
        name: str = "",
    ) -> ScheduleRecord | None:
        """Read the schedule keyed by ``(actor, name)``, ``None`` when absent."""
        ...

    async def update_schedule(
        self,
        schedule_id: UUID,
        *,
        cron_expr: str | None = None,
        timezone: str | None = None,
        dst_strategy: DstStrategy | None = None,
        overlap: CronOverlap | None = None,
        enabled: bool | None = None,
        payload_factory: str | PayloadFactoryCallable | None = None,
        static_payload: BaseModel | dict[str, object] | None = None,
        clear_payload_factory: bool = False,
    ) -> ScheduleRecord:
        """Update the supplied fields of a cron schedule.

        ``overlap=None`` leaves the stored suppression mode unchanged, and an
        ``overlap``-only change never recomputes ``next_fire_at``.
        """
        ...

    async def delete_schedule(self, schedule_id: UUID) -> None:
        """Delete a cron schedule; idempotent when it is already gone."""
        ...

    async def delete_schedule_by_name[P: BaseModel, R: BaseModel | None](
        self,
        actor: str | ActorRef[P, R],
        name: str = "",
    ) -> bool:
        """Delete the schedule keyed by ``(actor, name)``, reporting whether one existed."""
        ...

    async def disable_schedules_for_actors(
        self,
        actors: Collection[str],
        *,
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        """Disable the enabled schedules of *actors*, returning the count."""
        ...

    async def recover_auto_disabled_schedules(
        self,
        actors: Collection[str],
        *,
        names: Collection[str] | None = None,
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        """Re-enable auto-disabled schedules of *actors*, returning the count."""
        ...

    async def prune_orphan_schedules(
        self,
        specs: Collection[CronScheduleSpec | tuple[str, str]],
        *,
        owned_actors: Collection[str] = (),
        removed_actors: Collection[str] = (),
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        """Delete stored schedules outside the *specs* declarations, returning the count."""
        ...

    async def get_dead_letter(self, dead_letter_id: UUID) -> DeadLetterEntry | None:
        """Fetch one dead-letter episode, ``None`` when no retained episode has that id."""
        ...

    async def list_dead_letters(
        self,
        filters: DeadLetterFilter | None = None,
        *,
        limit: int = 50,
        cursor: str | None = None,
    ) -> DeadLetterPage:
        """Page open dead letters, newest first."""
        ...

    async def redrive_dead_letter(
        self,
        dead_letter_id: UUID,
        *,
        request_id: UUID | None = None,
        actor_by: str | None = None,
        max_attempts: int | None = None,
        time_budget: timedelta | None = None,
    ) -> RedriveOutcome:
        """Redrive one open dead letter by cloning its source job."""
        ...

    async def redrive_dead_letters(
        self,
        filters: DeadLetterFilter | None = None,
        *,
        limit: int = 100,
        batch_size: int = 100,
        request_id: UUID | None = None,
        actor_by: str | None = None,
        max_attempts: int | None = None,
        time_budget: timedelta | None = None,
        dry_run: bool = False,
    ) -> RedriveBatchResult:
        """Redrive up to *limit* open dead letters matching *filters*."""
        ...

    async def discard_dead_letters(
        self,
        target: DeadLetterFilter | Sequence[UUID],
        *,
        reason: str,
        actor_by: str | None = None,
        limit: int = 100,
        batch_size: int = 100,
        dry_run: bool = False,
    ) -> DiscardBatchResult:
        """Close open dead letters as discarded without redriving them."""
        ...

    async def queue_summary(
        self,
        *,
        limit: int = 200,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the timeout is part of the client contract, forwarded to the backend's bounded read.
    ) -> QueueSummary:
        """Read a bounded snapshot of the live queue backlog."""
        ...

    async def list_workers(
        self,
        *,
        liveness_seconds: int | None = None,
        limit: int = 200,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the timeout is part of the client contract, forwarded to the backend's bounded read.
    ) -> WorkerFleetSummary:
        """Read a bounded snapshot of the registered worker fleet.

        Raises :class:`NotImplementedError` on
        :class:`~taskq.testing.in_memory.InMemoryBackend`, which has no worker
        registry.
        """
        ...

    async def dead_letter_summary(
        self,
        *,
        sample_cap: int = DEAD_LETTER_DEPTH_SAMPLE_CAP,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the timeout is part of the client contract, forwarded to the backend's bounded read.
    ) -> DeadLetterSummary:
        """Read a bounded summary of the open dead-letter queue."""
        ...

    async def ping_redis(self, *, timeout: float = 2.0) -> bool:  # noqa: ASYNC109  # Why: the timeout is part of the client contract; the probe runs under asyncio.timeout internally.
        """Probe Redis connectivity with one bounded ``PING``."""
        ...
