"""Cross-cutting constants shared across the TaskQ library.

Centralises values that are referenced from multiple modules so that
producer and consumer always agree, e.g. the ``pg_notify`` channel name
used by the worker LISTEN consumer and the future
PostgresBackend enqueue path.
"""

import hashlib
import math
import re
from datetime import timedelta
from typing import Final
from uuid import UUID

__all__ = [
    "ADMIN_SNOOZE_MAX_SECONDS",
    "BIGINT_MAX",
    "BTREE_MAX_ITEM_BYTES",
    "BUDGET_EXHAUSTED_MESSAGE",
    "CANCEL_ORIGIN_ABANDONED",
    "CANCEL_ORIGIN_COOPERATIVE",
    "CANCEL_ORIGIN_FORCED",
    "CANCEL_ORIGIN_PARENT_CANCELLED",
    "CANCEL_ORIGIN_PEER_FAILURE",
    "CANCEL_ORIGIN_PENDING",
    "CANCEL_ORIGIN_UNREQUESTED",
    "DEAD_LETTER_DEPTH_SAMPLE_CAP",
    "DEFAULT_ACTOR_MOVE_LOCK_TIMEOUT_MS",
    "DEFAULT_ADMIN_ACQUIRE_TIMEOUT",
    "DEFAULT_ARCHIVE_RETENTION",
    "DEFAULT_CHUNK_SIZE",
    "DEFAULT_CLAIM_LEASE",
    "DEFAULT_CRON_PAYLOAD_FACTORY_TIMEOUT",
    "DEFAULT_DISPATCHER_COMMAND_TIMEOUT",
    "DEFAULT_EVENT_POLL_LIMIT",
    "DEFAULT_EVENT_RETENTION_BATCH_SIZE",
    "DEFAULT_EVENT_RETENTION_PERIOD",
    "DEFAULT_EVENT_VISIBILITY_DELAY",
    "DEFAULT_EVENT_WRITER_BATCH_SIZE",
    "DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS",
    "DEFAULT_KEYED_ROW_RECLAIM_BATCH_SIZE",
    "DEFAULT_KEYED_ROW_RECLAIM_PERIOD",
    "DEFAULT_MAX_KEYED_RESERVATIONS",
    "DEFAULT_MAX_PARTITION_RESERVATIONS",
    "DEFAULT_MAX_RETRY_BACKOFF",
    "DEFAULT_PROGRESS_MAX_SSE_CONNECTIONS",
    "DEFAULT_PRUNE_BATCH_SIZE",
    "DEFAULT_PRUNE_RETENTION",
    "DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS",
    "DEFAULT_RECLAIM_POLL_LIMIT",
    "DEFAULT_RESERVATION_BACKOFF",
    "DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE",
    "DEFAULT_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS",
    "ERROR_CLASS_ACTOR_DEREGISTERED",
    "ERROR_CLASS_BATCH_ABORTED",
    "ERROR_CLASS_DEADLINE_EXCEEDED",
    "ERROR_CLASS_HEARTBEAT_LOST",
    "ERROR_CLASS_MAX_ATTEMPTS_EXCEEDED",
    "ERROR_CLASS_WORKER_CRASHED",
    "EVENTS_CHANNEL_FMT",
    "IDEMPOTENCY_KEY_BYTES_CEILING",
    "MAX_ATTEMPTS_SMALLINT_CEILING",
    "MAX_ENQUEUABLE_MAX_ATTEMPTS",
    "MAX_IDEMPOTENCY_KEY_BYTES",
    "MAX_QUEUE_MAX_CONCURRENT",
    "MAX_RESULT_BYTES",
    "MIN_DEFERRAL_INTERVAL",
    "NO_DI_REGISTRY_REF",
    "PG_MAX_IDENTIFIER_BYTES",
    "PROGRESS_CHANNEL_FMT",
    "PROGRESS_GLOBAL_CHANNEL_FMT",
    "PROGRESS_ROOT_CHANNEL_FMT",
    "QUEUE_CONCURRENCY_PREFIX",
    "QUEUE_CONTROL_CHANNEL_FMT",
    "QUEUE_PARTITION_CONCURRENCY_PREFIX",
    "QUEUE_PARTITION_DIGEST_LOG_CHARS",
    "RATE_LIMIT_REDIS_TRANSIENT_RETRY_ATTEMPTS",
    "RATE_LIMIT_REDIS_TRANSIENT_RETRY_BACKOFFS_S",
    "RECLAIM_EVENT_VISIBILITY_DELAY",
    "RECLAIM_OUTBOX_RETENTION_MULTIPLIER",
    "RELEASE_EXIT_TAIL_SLACK_SECS",
    "RESERVATION_RETRY_HINT_MARGIN",
    "ROOT_JOB_ID_METADATA_KEY",
    "SMALLINT_MAX",
    "SMALLINT_MIN",
    "TERMINAL_WRITE_BUDGET_SECS",
    "UI_POOL_MAX",
    "USE_STATIC_CREDENTIALS_REF",
    "WAKE_CHANNEL_FMT",
    "WATCHDOG_METRICS_FLUSH_TIMEOUT_SECS",
    "WF_CANCEL_METADATA_KEY",
    "WF_CANCEL_PRINCIPAL_KEY",
    "WF_CANCEL_REASON_KEY",
    "WF_EMIT_CAPACITY_CHANNEL_FMT",
    "WF_LOOP_ESCALATION_STEP_KEY",
    "WF_ON_TERMINAL_PENDING_KEY",
    "WORKER_CHANNEL_FMT",
    "WORKFLOW_NOT_DRAINING_CLASS",
    "base_name_collides_with_reserved_prefix",
    "check_max_attempts_domain",
    "check_payload_float_constraints",
    "check_priority_domain",
    "events_channel",
    "normalize_fairness_key",
    "progress_channel",
    "progress_global_channel",
    "progress_root_channel",
    "queue_control_channel",
    "queue_partition_bucket_name",
    "queue_partition_digest",
    "queue_partition_queue_of",
    "quote_ident",
    "require_schema",
    "resolve_priority_stamp",
    "schema_lock_name",
    "validate_acquire_timeout",
    "validate_positive",
    "wake_channel",
    "wf_emit_capacity_channel",
    "worker_channel",
]

RECLAIM_EVENT_VISIBILITY_DELAY: Final[timedelta] = timedelta(seconds=2)
"""Trailing-watermark safety margin for ``poll_reclaim_events``.

``job_events.id`` (bigserial ``nextval``) and ``occurred_at``
(``clock_timestamp()``) are both stamped at INSERT time within the same
statement, so they are co-monotonic: whichever row was inserted first has
both the lower ``id`` and the earlier ``occurred_at``. Strictly, this
co-monotonicity is itself an assumption, not a guarantee: the two values
come from separate volatile calls which Postgres does not evaluate
atomically with respect to concurrent transactions, so in principle one
transaction can evaluate both of its own between another transaction's
``nextval`` and ``clock_timestamp()``, stamping a lower ``id`` with a
later ``occurred_at``, the exact inversion the watermark exists to
prevent. The window is nanosecond-scale and no occurrence is known, but
"by construction" is too strong a claim. A plain ``SELECT`` can never see
an uncommitted sibling row at all (it is invisible under MVCC, not just
filtered out), so no snapshot- or transaction-id-based predicate computed
only over *visible* rows can detect one. Instead, ``poll_reclaim_events``
only returns rows whose ``occurred_at`` is older than this margin: by the
time a row clears it, any transaction that could have inserted a
still-lower ``id`` has had at least as long to commit ,
so it must have either committed already (and is returned, correctly
ordered, in this or an earlier poll) or aborted (permanently gone, safe
to skip).

**This guarantee is conditional, not unconditional.** It assumes (a) the
non-interleaving of ``nextval``/``clock_timestamp()`` described above,
and (b) that no ``job_events`` writer takes longer than this margin
between its INSERT and its COMMIT. Sweep and terminal-write transactions
are a handful of single-round-trip statements with no external I/O, so
this is a generous
bound under normal operation, but it is an assumption enforced by
nothing in the SQL itself, not a property the query guarantees on its
own. Known ways it can be violated: lock contention delaying commit
after the ``FOR UPDATE SKIP LOCKED`` scan, a slow or overloaded database
extending that scan itself, a stalled/GC-paused worker holding the
transaction open, an abnormally large batch inserted in one
transaction, or a backward clock step (an NTP correction) between two
of a writer's ``clock_timestamp()`` calls: a step-back stamps a
higher-id row with an occurred_at far older than its true time, so its
eligibility window is measured from a false origin and it can clear the
margin while a lower-id sibling of the same commit is still held back.
The per-row age filter alone would then serve the higher-id row, the
consumer's cursor would advance past the lower-id row's position, and
that row would be unreachable to ``id > after_id`` forever. The poll's
held-back ceiling guards exactly this: the returned ids are capped
strictly below the lowest still-held-back matching row above the
cursor, so an inverted pair delays the higher-id row (delivered in a
later poll, once the lower-id row's own margin clears) instead of
losing it. The ceiling bounds delays only by the held row's own stamp
lie: a far-future-stamped row blocks its higher-id tail for the size
of that lie, a wait the margin does not measure. If a writer
transaction does exceed the margin, the
consequence is a **silently missed event**: a lower-``id`` row can
commit after the cursor has already advanced past its position, with
no error raised anywhere, the same failure mode this feature exists to
prevent, just pushed to a rarer trigger.

``PostgresBackend.check_reclaim_visibility_delay_risk`` turns this from a
silent failure into an operator-visible one: it reports any transaction
that has held ``job_events`` open longer than the margin (see
:class:`~taskq.backend._protocol.LongRunningJobEventsWriter`), a proxy
warning, not proof of an actual miss.  Every ``TaskQ.watch_reclaims`` and
``TaskQ.watch_events`` consumer runs it automatically on a slow cadence (60s, see
``taskq.client._event_cursor.VISIBILITY_RISK_CHECK_INTERVAL``) and logs the
stream's ``watch-reclaims-visibility-delay-at-risk`` or
``watch-events-visibility-delay-at-risk`` warning when it fires, so detection
is default-on rather than opt-in; it can also be called directly from a
dedicated monitoring/alerting loop (see ``docs/architecture.md``'s
crash-reclaim section for what it does and does not detect).
Configurable via
``WorkerSettings.reclaim_event_visibility_delay`` /
``TASKQ_RECLAIM_EVENT_VISIBILITY_DELAY`` and per-call via
``poll_reclaim_events(..., visibility_delay=...)``, raise it if sweeps
run under heavy contention or against large batches; lower it if lower
latency matters more and writes are known to be fast.
"""

DEFAULT_RESERVATION_BACKOFF: Final[timedelta] = timedelta(seconds=5)
"""Default backoff when ``RateLimitDecision.retry_after`` is ``None``.

Callers MUST coalesce via an identity check (``is None``), NOT truthiness,
because ``timedelta(0)`` is falsy and represents an allowed decision that
must be passed through unchanged.
"""

RESERVATION_RETRY_HINT_MARGIN: Final[timedelta] = timedelta(seconds=0.5)
"""Safety margin added to a slot denial's capacity-derived retry hint.

A denial for a full bucket reports the earliest held lease's expiry as
its ``retry_after`` (computed against the same server clock that stamps
the leases), so the denied job re-attempts when capacity can actually
free rather than on a fixed cadence. The margin covers the distance
between the hint's read and the re-attempt's arrival, the denial write,
the scheduled-to-pending promotion and the next dispatch round, which
is milliseconds of scheduling latency, not holder processing: a live
holder's heartbeat extends its lease before expiry, so waiting past the
expiry instant never guarantees the slot is free anyway. Sub-second
hints are additionally floored by ``MIN_DEFERRAL_INTERVAL`` downstream,
so the margin's real work is on multi-second lease horizons where it is
noise by design.
"""

RATE_LIMIT_REDIS_TRANSIENT_RETRY_ATTEMPTS: Final[int] = 3
"""Total acquire attempts against Redis before the dependency-unavailable
decision, one initial attempt plus two retries.

Why retry at all: a TRANSIENT connection failure (a blip of 100ms to 1s,
the container co-tenancy shape) takes the same fail-closed path as a
persistent outage without the bounded retry, so a
redis-only deployment denied a legitimate request the store could have
served a quarter-second later. Weather gets a bounded retry, lies get
the sentinel: the retry arm exists ONLY for the connection family
(``redis.ConnectionError``/``redis.TimeoutError``, the error reaching
the SERVER), never for the store-lie classification
(:class:`~taskq.exceptions.RateLimitStoreCorrupt`, a reply that arrived
and is wrong) and never for the cannot-serve ``ResponseError`` siblings
(READONLY, OOM), all of which fail closed on first sight.

Why bounded at three: the budget caps the added latency a PERSISTENT
outage pays before the fail-closed decision (1.0s of backoff below) on
the hot admission path, and pins the attempt count so a replay cannot
loop. See :data:`RATE_LIMIT_REDIS_TRANSIENT_RETRY_BACKOFFS_S` for the
double-spend trade the retry accepts.
"""

RATE_LIMIT_REDIS_TRANSIENT_RETRY_BACKOFFS_S: Final[tuple[float, ...]] = (0.25, 0.75)
"""Backoff sleeps (seconds) between the transient-retry attempts, one
per retry, so ``len(...) == RATE_LIMIT_REDIS_TRANSIENT_RETRY_ATTEMPTS - 1``.

Geometric like the repo's other ladders (workgroup restart 0.5/2.0,
notify reconnect 1.0/2.0) but compressed: the sequence SUMS to 1.0s,
the ceiling of the observed blip window, so the retry budget covers a
blip of 100ms to 1s and a persistent outage pays at most one extra
second before the fail-closed decision. The accepted trade: a
connection error can mask an APPLIED script (the reply lost in
flight), and the retry re-runs the acquire, so a fixed-quota token can
be spent twice by one admission. Over-admitting one token during a
sub-second blip is judged the smaller failure against the alternative,
the certain denial of a request the healthy store would have allowed;
the deny arm (the fallback, then the sentinel) stays exactly as it
was.
"""

CANCEL_ORIGIN_COOPERATIVE: Final[str] = "CancelledCooperatively"
"""``error_class`` a phase-1 cancel's terminal write stamps.

The actor was running, observed the cancel request while it was still
being asked (``cancel_phase = 1``) and stopped, the worker's terminal
write (``mark_cancelled``) is the one that moved the row.
"""

CANCEL_ORIGIN_FORCED: Final[str] = "CancelledForced"
"""``error_class`` a phase-2 cancel's terminal write stamps.

The actor did not yield to the request, the heartbeat loop escalated
(``cancel_phase = 2``) and ``task.cancel()`` interrupted it, the actor
had to be stopped, which is operationally distinct from a cooperative
yield: this actor ignored a cancellation request and needs looking at.
"""

CANCEL_ORIGIN_ABANDONED: Final[str] = "CancelAbandoned"
"""``error_class`` the abandon write (``mark_abandoned``) stamps.

The actor did not yield within the cancellation graces, so the ladder
took the row away from it. Operationally distinct from a cooperative
cancel: this actor needs looking at.
"""

CANCEL_ORIGIN_PENDING: Final[str] = "CancelledBeforeStart"
"""``error_class`` a cancel of a not-yet-running job stamps.

The job never reached a worker, so no attempt exists to explain and no
actor-level hook can have run for it. Covers the single-job request
(``write_cancel_request``) and the bulk filter (``cancel_where``) alike ,
the same outcome must read the same way whichever path produced it.

Why ``error_class`` rather than a new column or a ``job_status`` value:
the three origins are one dimension of one terminal state, every terminal
failure path already self-describes through this column
(``DeadlineExceeded``, ``WorkerCrashed``, ``ActorDeregistered``), and the
admin UI, ``taskq doctor`` and the archive all read it already. A status
enum change would break every consumer of the eight-value union for a
distinction that is not a different state. The cancel is recorded
durably on the row itself: a row whose cancel timestamp is set is
cancelled, never re-available.
"""

CANCEL_ORIGIN_PEER_FAILURE: Final[str] = "CancelledByPeerFailure"
"""``error_class`` the workflow fail-closed peer-cascade stamps.

A running peer was cancelled because a SIBLING's terminal failure failed
their shared join closed — the cancel nobody requested and no hook ran
for. The structured record rides the row's ``metadata.peer_cancel``
(``{"by": "peer_failure", "cascade_from": <the failed node's id>}``); the
error_class marker is the `by` leg, so the admin's cancel-origin reads
and the cancelled-jobs dashboards read the peer-cancel the same way they
read every other cancel origin (the same-outcome-same-record doctrine).
"""

CANCEL_ORIGIN_PARENT_CANCELLED: Final[str] = "CancelledByCancelledParent"
"""``error_class`` the workflow sweep stamps on a join no parent can resolve.

A pending join-wait row whose fan-in can never land because one of its
parents terminalized ``cancelled`` — a cancel resolves nothing on every
edge policy, so the join can neither fire nor reconcile. The sweep
terminalizes the row instead of leaving it (and its run) live forever,
and names the graph origin here rather than reusing
``WORKFLOW_CANCELLED_CLASS``, whose meaning is "the operator's workflow
cancel moved this row": a live run nobody cancelled must not read as
an operator cancel on the cancel-origin dashboards. The structured
record rides ``metadata.cancelled_parent`` / ``metadata.cancelled_step``
(the same-outcome-same-record doctrine of
:data:`CANCEL_ORIGIN_PEER_FAILURE`).

Root maintenance stamps the same marker on the converged ``__flow__``
root row when the run becomes ``cancelled`` because of such a join, so the
run's verdict names the graph origin instead of reading as a reasonless
cancel. Root maintenance only ever finalizes a ``running`` root, and an
operator cancel stamps the root terminal itself, so an operator's marker
and reason are never touched by it.
"""

ERROR_CLASS_DEADLINE_EXCEEDED: Final[str] = "DeadlineExceeded"
"""``error_class`` the schedule_to_close deadline arms stamp (the retry
and retry-after terminal writes, the deadline sweep, the
``mark_interrupted`` deadline arm). One literal, every surface: the row,
the attempt record, and the state_change event detail must read the same
or an operator cross-reading them sees two different incidents."""

ERROR_CLASS_MAX_ATTEMPTS_EXCEEDED: Final[str] = "MaxAttemptsExceeded"
"""``error_class`` the retry-budget-exhausted arm stamps when a job's
attempts are spent."""

BUDGET_EXHAUSTED_MESSAGE: Final[str] = "retry budget exhausted"
"""``error_message`` the retry-budget-exhausted arm records (the row, the
attempt record, and the workflow deferral's exhausted verdict — one
literal, every surface)."""

ERROR_CLASS_WORKER_CRASHED: Final[str] = "WorkerCrashed"
"""``error_class`` the leader sweeps stamp on a row whose worker died
with its lease held (lock expiry, heartbeat timeout), where the worker
cannot describe its own death."""

WORKFLOW_NOT_DRAINING_CLASS: Final[str] = "WorkflowNotDrainingError"
"""``error_class`` stamped by the durable non-drainage refusal: a
genuine child failure exhausted its declared retry policy AND the root
terminal ``failed`` committed, while an exact parked source still
represents un-emitted work — INCLUDING the first page when no cursor has
committed (the absent key means zero pages have committed, not that the
park is empty) — the committed proof that the run is provably not
draining. This is a durable string value only: it is deliberately NOT
a Python class, is never raised into an author frame, and is not an
attribute of :mod:`taskq.workflows`. Neither a duration nor a wait count
participates in the proof."""

ERROR_CLASS_HEARTBEAT_LOST: Final[str] = "HeartbeatLost"
"""``error_class`` the heartbeat isolate-recovery arm stamps, distinct
from ``ERROR_CLASS_WORKER_CRASHED`` on purpose: the worker may still be
alive but has lost its say in the row."""

ERROR_CLASS_ACTOR_DEREGISTERED: Final[str] = "ActorDeregistered"
"""``error_class`` actor deregistration stamps on the not-yet-running
jobs it cancels."""

ERROR_CLASS_BATCH_ABORTED: Final[str] = "BatchAbortedError"
"""``error_class`` batch abort stamps on the not-yet-running jobs it
cancels."""

CANCEL_ORIGIN_UNREQUESTED: Final[str] = "CancelledWithoutRequest"
"""``error_class`` a terminal cancel of a row that carries no cancel request.

``mark_cancelled`` is reachable at ``cancel_phase = 0`` with
``cancel_requested_at IS NULL``: the consumer's ``CancelledError`` handler
routes there for any cancellation no controller stamped, a sibling task
crash inside a TaskGroup, an actor raising its own ``CancelledError``, a
child-task cancellation leaking through an await. A CASE keyed
on the phase alone would stamp such rows ``CancelledCooperatively``, a
marker whose meaning is that an operator asked and the actor yielded. This
origin is the truthful stamp for the same terminal state: the worker's
runtime decided the cancellation on its own, and the distinguishing
evidence on the row is exactly the absent request
(``cancel_requested_at IS NULL``, ``cancel_phase = 0``). The row still
terminalises, the attempt still stands, and the marker joins the other
origins on the row, the attempt, and the event detail through
``upd.error_class``, so the three audit surfaces cannot disagree.
"""

ADMIN_SNOOZE_MAX_SECONDS: Final[int] = 2_592_000
"""The longest operator snooze a single admin request may request.

Thirty days. An operator deferral is a "come back to this later" control,
not a scheduler: a request beyond this bound is a caller bug or an attempt to
park a job indefinitely, so both the HTTP boundary and the backends refuse it
outright instead of clamping it into a value the operator never asked for.
The window is wide enough to cover every plausible human deferral (a
maintenance window, a holiday shutdown) and narrow enough that a fat-fingered
extra digit fails loudly at the boundary rather than silently deferring a job
for years.
"""

MIN_DEFERRAL_INTERVAL: Final[timedelta] = timedelta(seconds=1)
"""Minimum effective delay a NON-consuming deferral reschedules out.

A ``Snooze``, a ``RetryAfter(consume_budget=False)``, and an admission
denial's ``retry_after`` all hand their delay to ``mark_snoozed``'s
snooze arm, which maps it onto ``scheduled_at``.  Without a floor, a
zero delay parks the job ``pending`` at ``clock_timestamp()``, first
in every dispatch round (``ORDER BY scheduled_at``) and instantly
re-claimable, so one job monopolises a worker slot in a claim/refund
round trip per cycle.  Both non-consuming arms therefore apply
``GREATEST(delay, this interval)`` to guard the same edge: a non-future
delay is rejected outright because it feeds back into the head of the
dispatch queue, monopolising a slot.

A consuming ``RetryAfter`` is exempt: an immediate retry is a real
execution, bounded by the budget it spends, not a deferral competing
for the head of the dispatch order.
"""

DEFAULT_MAX_RETRY_BACKOFF: Final[timedelta] = timedelta(hours=24)
"""Default ceiling on a single retry's backoff.

Why 24 h: it is one standard on-call rotation, so a job whose backoff has
reached the ceiling is retried at least once per shift and never waits
longer than the window in which someone is watching. The effective ceiling is
``WorkerSettings.max_retry_backoff``; this is the value that setting
defaults to, and the fallback every retry-computation signature carries
so a caller that constructs one directly (tests, the in-memory backend)
gets the same cap as a worker loaded from settings. Named here because
six call sites had it as an independent literal, where a change to one
would have silently disagreed with the rest.
"""

DEFAULT_MAX_KEYED_RESERVATIONS: Final[int] = 10_000
"""Default ceiling on tracked keyed-reservation entries and their pending reclaims.

The effective value is ``WorkerSettings.max_keyed_reservations``; this
constant is that setting's default, and the fallback every
keyed-reservation bound carries when no settings object is in scope.
Two structures carry the ceiling: the registry's in-process tracking
dict (the entry cap, enforced on the acquisition path) and the
pending-reclaim set of evicted keyed buckets awaiting their
``reservation_slots`` row deletion (its record cap, passed by both
eviction call sites, the per-worker sweep and the opportunistic
eviction on the acquisition path). The pending set is NOT bounded by
the tracked-entry count: entries are evicted and re-materialised in
waves, so pending accumulates across waves up to its own cap, at which
point eviction is vetoed until the drain empties it. The heal-stamp
dicts sit at or below the tracked-entry count (they ride the
registration lifecycle). Named here so the settings default and the
registry fallback cannot drift apart.
"""

DEFAULT_MAX_PARTITION_RESERVATIONS: Final[int] = 10_000
"""Default ceiling on tracked queue-partition reservations and their reclaims.

The effective value is ``WorkerSettings.max_partition_reservations``; this
constant is that setting's default and the fallback the partition bounds
carry when no settings object is in scope. It is deliberately a SEPARATE
budget from :data:`DEFAULT_MAX_KEYED_RESERVATIONS`: partition buckets are
created by the fleet's admission path out of caller-controlled fairness key
cardinality, so sharing one ceiling would let a noisy tenant population
fill the budget and evict (or refuse) a user's declared keyed reservations,
and the reverse.

Three structures carry the ceiling: the registry's partition tracking dict
(the entry cap, enforced on the admission path), the pending-reclaim set of
evicted partition buckets awaiting their ``reservation_slots`` row deletion
(its record cap), and the same per-worker sweep wiring the keyed sets use.
"""

DEFAULT_CLAIM_LEASE: Final[timedelta] = timedelta(seconds=60)
"""Default lifetime of a claimed row's lease before recovery may reclaim it.

This is ``WorkerSettings.lock_lease``'s default and the fallback lease the
reclaim sweep grants a row marked by a caller-owned emit whose page committed
after its emit-time lease lapsed. The leader threads the configured value;
the fallback serves callers constructed without settings.
"""

DEFAULT_DISPATCHER_COMMAND_TIMEOUT: Final[float] = 5.0
"""Default per-query timeout for the dispatcher pool and leader connections.

The effective value is ``WorkerSettings.dispatcher_command_timeout``; this
constant is that setting's default and the finite fallback used by recovery
paths constructed without a settings object (the cancelled-claim sweep and
``FlowRunner``'s out-of-band settlement). ``asyncpg.Pool.acquire`` waits
forever without one, so an exhausted pool would park the leader's sole
recovery owner of a cancelled workflow claim with no timeout, metric, or
warning. Named here so the setting's default and those fallbacks cannot
drift apart.
"""

DEFAULT_ADMIN_ACQUIRE_TIMEOUT: Final[float] = 5.0
"""Default timeout (seconds) for admin UI, progress, and SAML pool checkouts.

The effective value is ``TaskQSettings.admin_acquire_timeout``
(``TASKQ_ADMIN_ACQUIRE_TIMEOUT``); this constant is that setting's default and
the finite fallback used when no settings object is bound on ``app.state``
(for example, a direct or hand-wired SAML replay store).
"""

DEFAULT_PROGRESS_MAX_SSE_CONNECTIONS: Final[int] = 50
"""Default per-job progress SSE cap for one standalone router or admin app.

The effective value is ``TaskQSettings.progress_max_sse_connections``
(``TASKQ_PROGRESS_MAX_SSE_CONNECTIONS``); this constant is that setting's
default and the fail-closed fallback used when no settings object is bound on
``app.state``.
"""

DEFAULT_CRON_PAYLOAD_FACTORY_TIMEOUT: Final[float] = 5.0
"""Default per-call timeout (seconds) for a cron schedule's payload factory.

The effective value is ``TaskQSettings.cron_payload_factory_timeout``
(``TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT``), shared by the worker cron tick and
the admin UI run-now path; this constant is that setting's default and the
fallback used by direct callers of :func:`taskq.cron.resolve_payload` that omit
``timeout_s``.
"""

UI_POOL_MAX: Final[int] = 4
"""Ceiling on the standalone admin UI's PostgreSQL pool (``taskq ui serve``).

Each live UI pool has at most this many connections, shared by the page
renders and the SSE ``LISTEN`` streams (which may hold at most half of it,
``UI_POOL_MAX // 2``). It is not an operator knob: no setting raises it, so
the static-DSN pool clamps a ``TASKQ_POOL_MIN_SIZE`` floor above it at
startup instead of refusing to boot. A provider-backed credential rotation
builds the replacement pool before closing the old one, so the transient
per-process budget is twice this ceiling. The value is public - re-exported
from :mod:`taskq.cli` and :mod:`taskq.web.admin` too - so capacity and
connection-budget tooling can count the UI's share of ``max_connections`` by
importing it instead of restating the number.
"""

DEFAULT_PRUNE_BATCH_SIZE: Final[int] = 10000
"""Default rows deleted per batch by the prune and archive-expiry sweeps.

The effective value is ``WorkerSettings.prune_batch_size``; the sweep
functions carry it as a signature default for direct callers. Batching at
all is what keeps a prune off a long-held lock; the size itself is the
lock-duration / round-trip trade-off.
"""

DEAD_LETTER_DEPTH_SAMPLE_CAP: Final[int] = 1000
"""Open dead-letter episodes the leader's depth sample reads before saturating.

``dead_letter_entries`` holds every unresolved episode AND every closed one
until the closed-episode prune reaches it, so an episode storm is an
unbounded population the sampler must not walk: the sample reads at most
``cap + 1`` rows through ``dead_letter_entries_open_entered_idx`` (the open
table's keyset order), which keeps one leader tick's read strictly O(cap)
regardless of table size. The ``+ 1`` is what distinguishes "exactly cap"
from "at least cap + 1": the gauge reads ``cap + 1`` at or above saturation,
i.e. a lower bound, and the companion oldest-age gauge stays exact.

Why 1000: it matches the other sampler caps (``actor_backlog``,
``terminal_hooks_pending``), an episode count above it is already far past
any operator's triage capacity, and the alert's threshold sits well below
the saturation point so a saturated gauge still fires. Shared here because
the sampler, the gauge description and the alert rules' threshold bound all
quote the same number.
"""

DEFAULT_ACTOR_MOVE_LOCK_TIMEOUT_MS: Final[int] = 30_000
"""Default bounded wait, in ms, for an actor queue move's advisory locks.

Governs both locks a move acquires before writing anything: the per-actor
move lock (serializing moves of one actor) and the target queue's move slot
(shared, held from the carry to the flip, fencing concurrent queue purges).
Moves serialize without holding a transaction or row lock across the backlog
drain. A move waiting behind another holder gives up after this budget and
raises ``ActorMoveLockTimeoutError`` before writing anything, so a wedged
holder cannot park contenders indefinitely.
"""

DEFAULT_EVENT_WRITER_BATCH_SIZE: Final[int] = 100
"""Default rows per committed batch for every writer of ``job_events`` rows.

Why a bound at all: :data:`RECLAIM_EVENT_VISIBILITY_DELAY` (2 s) conditions
``poll_reclaim_events``' trailing-watermark guarantee on no ``job_events``
writer holding its transaction open longer than the margin between INSERT
and COMMIT, and explicitly names "an abnormally large batch inserted in one
transaction" as a violation. A batch cap plus a server-side
``statement_timeout`` (:data:`DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS`)
turn that invariant from a hope into an enforced property: the timeout is
the enforcement, the batch size merely keeps a healthy database off it.

Why 100: the measured cost of a two-statement reclaim batch is ~0.85 ms per
row, so 100 rows is ~85 ms on loopback and ~300 ms at a 3 ms managed-Postgres
round trip, a 6x margin under the 2 s watermark at the RTT the derivation
targets. Loopback extrapolation, not a managed-instance measurement; the
effective value is operator-tunable via ``WorkerSettings.event_writer_batch_size``
and the ``statement_timeout`` remains the guard if the constant is wrong for
a given deployment.

Deliberately NOT :data:`DEFAULT_PRUNE_BATCH_SIZE` (10,000): prune writes no
``job_events`` rows and iterates aggregate rows, so it is a different risk
class. Anything that writes one ``job_events`` row per input row, the
expired-lock, deadline and scheduled-to-pending sweeps, bulk cancel, actor
deregistration, uses this constant (or the setting that defaults to it).

The reduced degradation tier is a quarter of the effective size
(``max(1, size // 4)``), computed where the tier is selected: it exists so a
database that keeps cancelling sweep batches gets smaller bites, not so it
gets another operator knob.
"""

DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS: Final[int] = 1750
"""Server-side ``statement_timeout`` for one event-writer batch transaction.

7/8 of the 2 s :data:`RECLAIM_EVENT_VISIBILITY_DELAY` default: the batch must
fit inside the visibility margin, and the server aborts it if it does not ,
arriving as ``QueryCanceledError`` (SQLSTATE 57014), which the sweep loops
treat as transient. Applied with ``SET LOCAL`` inside the batch transaction
only: a session-level ``SET`` would outlive the pooled connection's checkout
and silently cap unrelated borrowers (dispatch, archive) at a timeout they
never asked for.
"""

DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE: Final[int] = 200
"""Default per-transaction row cap for bounded foreground schedule bulk drains
(``disable_schedules_for_actors``, ``recover_auto_disabled_schedules``, and
``prune_orphan_schedules``)."""

DEFAULT_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS: Final[int] = 4000
"""Server-side ``statement_timeout`` (ms) for one foreground schedule bulk-drain batch.

Independent of :data:`DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS` (1750 ms):
``disable_schedules_for_actors``, ``recover_auto_disabled_schedules``, and
``prune_orphan_schedules`` write only ``cron_schedules`` rows and never insert
``job_events``, so they are not constrained by the 2 s
:data:`RECLAIM_EVENT_VISIBILITY_DELAY` watermark. Sized
at 80% of :data:`DEFAULT_DISPATCHER_COMMAND_TIMEOUT` (5.0 s), matching
:data:`DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS`, so an overloaded database or
contended row lock aborts cleanly server-side (SQLSTATE 57014) before the
client-side command timeout fires. Configurable via
``TaskQSettings.schedule_drain_statement_timeout_ms``
(``TASKQ_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS``).
"""

DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS: Final[int] = 4000
"""Server-side ``statement_timeout`` for one prune/archive-expiry batch.

80% of the default ``dispatcher_command_timeout`` (5.0 s): the prune
family runs its batches on dispatcher-pool connections, and the pool's
client-side ``command_timeout`` fires as an opaque ``TimeoutError``, so
the server-side bound is deliberately the *smaller* of the two. An
overloaded database then aborts the batch server-side
(``QueryCanceledError``, SQLSTATE 57014, the transient family the
:class:`~taskq.backend._sweeps.SweepBatchSizer` breaker counts), and the
breaker latches a reduced batch size for the next attempt, instead of the
client cancelling with no degradation signal. A maintenance loop pairs a
per-query timeout with a reduced-batch circuit breaker so an overloaded
database can drain under controlled batch sizes; the dispatcher pool's
shared command timeout is the tighter ceiling this family must live under,
so the reduced tier, not a longer timeout, is what makes a loaded
database drainable. The effective value is derived from the configured
``dispatcher_command_timeout`` by the prune loops
(:mod:`taskq.worker._leader_sweeps`); this constant is the signature
default for direct callers and matches the default deployment shape.
"""

DEFAULT_PRUNE_RETENTION: Final[timedelta] = timedelta(days=30)
"""Fallback retention for a terminal status with no configured period.

The sweep builds ``retention_per_status`` from the per-status settings
(``prune_retention_succeeded``/``failed``/``cancelled``/``abandoned``,
crashed sharing abandoned's field); it uses this constant when that dict
has no entry for a status, so a status added to ``TERMINAL_STATUSES``
without a matching setting is retained rather than pruned immediately.
(``WorkerSettings.prune_retention_period``, the global-fallback field,
is currently INERT - the per-status fields cover every terminal status,
see its own description.)
"""

DEFAULT_ARCHIVE_RETENTION: Final[timedelta] = timedelta(days=365)
"""Default retention window for rows archived to ``jobs_archive`` before hard-deletion.

Single source of truth shared by ``WorkerSettings.archive_retention_period`` and
:func:`taskq.testing.pg.prune_terminal_jobs`. Each archived row's ``expire_at``
is stamped as ``archived_at + archive_retention``.
"""

DEFAULT_EVENT_RETENTION_PERIOD: Final[timedelta] = timedelta(days=7)
"""Default age at which ``job_events`` rows become deletable, regardless of
parent-job status.

The effective value is ``WorkerSettings.event_retention_period``
(``timedelta(0)`` there disables the sweep entirely); this constant is the
setting's default. The crash-reclaim outbox slice
(``kind='state_change' AND detail->>'reason'='lock_expired'``) is kept
``RECLAIM_OUTBOX_RETENTION_MULTIPLIER`` times this window before the same
sweep deletes it (see that constant for the derivation).

Why 7 days: events are narration, the durable forensic record for a job
is jobs/jobs_archive plus job_attempts/job_attempts_archive, kept for the
30-90 day prune windows and the 365-day archive window, so the event
window only has to bound event volume, not match job retention. At the
measured ~2 events/job and 100 jobs/s, 7 days is ~26 GB steady state
against ~110 GB at 30 days, while staying at or under the shortest
job-retention window (30 d) so events never outlive the shortest
observation an operator could reasonably run.
"""

DEFAULT_EVENT_RETENTION_BATCH_SIZE: Final[int] = 10000
"""Default ``job_events`` rows deleted per committed batch by the retention
sweep.

The effective value is ``WorkerSettings.event_retention_batch_size``; the
sweep function carries it as a signature default for direct callers. The
bound keeps one sweep call's DELETE a constant-size statement against any
backlog size. 10_000 matches the prune family's batch rather than the
100-row event-writer bound: the retention sweep writes no ``job_events``
rows, so the ``RECLAIM_EVENT_VISIBILITY_DELAY`` INSERT-to-COMMIT margin
that caps event *writers* does not bind it, the general
bounded-per-transaction rule does.
"""

DEFAULT_KEYED_ROW_RECLAIM_PERIOD: Final[timedelta] = timedelta(hours=1)
"""Default idle age at which fleet-reclaimable keyed rows (keyed
``reservation_slots`` rows; PG-state-backed keyed ``rate_limit_buckets``
rows) become deletable by the maintenance leader's fleet sweep.

The effective value is ``WorkerSettings.keyed_row_reclaim_period``
(``timedelta(0)`` there disables the sweep entirely); this constant is the
setting's default. Why 1 hour: it is the SAME threshold the in-process
registry eviction uses (``taskq.ratelimit.registry._KEYED_IDLE_THRESHOLD``)
, a keyed entry the registry would already have evicted for idleness is
exactly the entry whose rows the fleet sweep may reclaim, so the two
reclamation tiers converge instead of the fleet sweep racing ahead of the
registry's own idleness definition and churning rows under still-tracked
buckets (the acquire-path heal covers the overlap, but the churn is
pointless when one threshold serves both tiers).
"""

DEFAULT_KEYED_ROW_RECLAIM_BATCH_SIZE: Final[int] = 256
"""Default bound on the fleet reclaim sweep's committed batch per tick.

The effective value is ``WorkerSettings.keyed_row_reclaim_batch_size``. The
unit is BUCKETS for ``reservation_slots`` (each bucket's full slot row set
deletes together, a partial delete would shrink configured capacity) and
ROWS for ``rate_limit_buckets`` (one row per bucket). Why 256: it matches
the in-process pending-reclaim drain's per-statement slice
(``_DEFAULT_RECLAIM_BATCH_NAMES`` in ``taskq.ratelimit.registry``), so both
reclamation tiers move keyed rows at the same constant-size rate, at the
default 30 s sweep interval that is ~512 buckets/min against a backlog
bounded by the per-worker keyed caps, and one tick's write set stays
independent of that backlog.
"""

RECLAIM_OUTBOX_RETENTION_MULTIPLIER: Final[int] = 100
"""How many times the ordinary retention window the crash-reclaim outbox
slice (``kind='state_change' AND detail->>'reason'='lock_expired'``) is
kept before the retention sweep presumes its consumer gone and deletes it.

The outbox cannot be exempt at every age: a fleet with NO
``TaskQ.watch_reclaims`` consumer would then retain every ``lock_expired``
event forever (unbounded growth), and an event committed below a watermark
cursor that already passed it is unreachable to ``poll_reclaim_events``
(``id > $1`` cannot go back), without an age cap such a row is BOTH
undeliverable and undeletable, permanently lost signal AND permanent
storage. But it also cannot be deleted at the ordinary retention age: the
carve-out exists so a consumer whose cursor has not reached a row yet
still sees it. The multiplier composes the two: an unconsumed outbox row
outlives ordinary events by this factor of the configured retention, then
is deleted, bounded, but far beyond any healthy consumer's lag.

Why 100 exactly: it must clear BOTH pinned ages with headroom on either
side. Upward, a 400-day-old outbox row must survive a sweep call at
30-day retention (``test_lock_expired_reclaim_outbox_is_exempt_from_
retention``, the guard rail the original carve-out pinned): 100 x 30 d ≈
3000 d, 7.5x headroom. Downward, a 1-hour-old unconsumed row must be
deleted by a 1-second-retention drain (``test_rt_orphans_outbox_immortal_
events``, the no-consumer bound): 100 x 1 s = 100 s, 36x headroom. Any
value in (~13.4, 3600) satisfies both pins; 100 sits logarithmically
midway and reads as "two orders of magnitude more patience than the
narration slice gets."
"""

DEFAULT_CHUNK_SIZE: Final[int] = 1000
"""Default rows per round trip for the chunked bulk-job APIs.

Why 1000: it keeps a single chunk's parameter array well inside asyncpg's
comfortable range while amortising the round trip. Every caller can
override it per call via ``chunk_size=``; this is only the default, shared
so the client, backend and SQL layers cannot drift apart.
"""

DEFAULT_RECLAIM_POLL_LIMIT: Final[int] = 100
"""Default rows per ``poll_reclaim_events`` call.

Why shared: this default is declared on the Backend protocol and repeated
by every implementation. If they drift, a caller relying on the protocol
default silently gets a different batch size per backend, the same class
of divergence that made the in-memory and Postgres backends disagree
before. The value itself is a poll batch, not a tuning knob: callers that
care pass ``limit=`` explicitly.
"""

DEFAULT_EVENT_POLL_LIMIT: Final[int] = DEFAULT_RECLAIM_POLL_LIMIT
"""Default rows per ``poll_job_events`` call.

Derived from :data:`DEFAULT_RECLAIM_POLL_LIMIT` rather than restated: both
seams tail the same ``job_events`` table by its primary key, so one poll
batch size serves both and cannot drift between them.
"""

DEFAULT_EVENT_VISIBILITY_DELAY: Final[timedelta] = RECLAIM_EVENT_VISIBILITY_DELAY
"""Default trailing-watermark margin for ``poll_job_events`` and
``latest_event_id``.

Derived from :data:`RECLAIM_EVENT_VISIBILITY_DELAY`: the margin answers
"how long may a ``job_events`` writer hold its INSERT-to-COMMIT window",
which is a property of the writers, not of any one consumer's filter. A
separate destination constant would let the two event feeds disagree about
the same writers' bound. This constant is the default the protocol's
shared validation and ``InMemoryBackend`` apply when a call passes
``None``; a configured ``PostgresBackend`` instead falls back to its own
``reclaim_event_visibility_delay`` (from
``WorkerSettings.reclaim_event_visibility_delay``), which itself defaults
to this value - one writer bound serving both the page scan's trailing
watermark and the ``"latest"`` startup anchor.
"""

TERMINAL_WRITE_BUDGET_SECS: Final[float] = 5.0
"""Wall-clock budget for one retried pool-path terminal write.

The canonical value behind ``taskq.worker._handlers._TERMINAL_WRITE_BUDGET``
(and the retry loop's attempt backoff fitting inside it). The settings
layer reads the same number for the release park's lease cap
(``WorkerSettings.release_park_lease_cap``: ``lock_lease`` minus
``heartbeat_interval`` minus this budget). That cap is the protection that
puts the parked release write ahead of the earliest lease reclaim. There
is deliberately no cross-field rejection at settings load for that shape.
Sharing the constant here is what keeps the cap and the retry budget from
drifting apart.
"""

USE_STATIC_CREDENTIALS_REF: Final[str] = "taskq.auth:USE_STATIC_CREDENTIALS"
"""The ``module:attr`` reference that selects static DSN/URL authentication.

An operator writes this ref in ``TASKQ_PG_CREDENTIAL_PROVIDER`` /
``TASKQ_REDIS_CREDENTIAL_PROVIDER`` (or the matching flag) to opt one service
into static credentials deliberately. It is a fact about two consumers, so it
lives here rather than in either: :mod:`taskq.auth` resolves the reference to
its :data:`~taskq.auth.USE_STATIC_CREDENTIALS` sentinel, and
:mod:`taskq.settings` exempts exactly this literal from the credential-provider
pool-floor refusal.
"""

NO_DI_REGISTRY_REF: Final[str] = "taskq.di:NO_DI_REGISTRY"
"""The ``module:attr`` reference that declares a worker has no application providers.

An operator writes this ref in ``--di-registry`` / ``TASKQ_DI_REGISTRY`` to opt
out of DI deliberately - including from an inherited environment, where it
overrides an ambient ``TASKQ_DI_REGISTRY``. It is a fact about two consumers, so
it lives here rather than in either, exactly as
:data:`USE_STATIC_CREDENTIALS_REF` does: :mod:`taskq.di` resolves it, and the
operator CLI names it in help text and in its refusals.
"""

WATCHDOG_METRICS_FLUSH_TIMEOUT_SECS: Final[float] = 2.0
"""Hard join bound on the pre-``os._exit`` metrics flush.

The canonical value behind ``taskq.worker._watchdog._METRICS_FLUSH_TIMEOUT_SECS``.
Shared to ``taskq.constants`` for the same reason as the budget above: it
is one of the three terms of the release hold's exit tail
(``WorkerSettings.release_exit_tail_seconds``), and the settings-layer
lease arithmetic that guards the disown path must not re-declare it.
"""

RELEASE_EXIT_TAIL_SLACK_SECS: Final[float] = 1.0
"""Fixed slack term of the release hold's exit tail.

Covers the unbounded-but-small synchronous work ``trip()`` performs between
the deadline check and the flush: the task-stack render and the critical
log write. Neither has a bound of its own (a full stderr pipe under a slow
docker logging driver outlives any fixed slack: documented as the
residual in docs/guides/workers.md), so a second is a heuristic, chosen
generous against dozens of live tasks on a loaded loop; the cost of
over-padding a release hold is latency, never overlap. Canonical home is
here so the settings-layer tail and the worker-layer hold read one number.
"""

MAX_RESULT_BYTES: Final[int] = 65536
"""Default maximum serialised byte length of a job's terminal result dict.

The effective cap is ``WorkerSettings.result_max_bytes``
(``TASKQ_RESULT_MAX_BYTES``), which defaults to this value; this constant
is what the enforcement points fall back to when no settings object is in
scope (a direct ``Backend`` call, the in-memory backend).

Enforced on both the consumer success path (before ``mark_succeeded``) and
the backend terminal-write path (inside ``_mark_succeeded_on_conn``) so a
result that slips past the consumer check is still rejected at the storage
boundary. Nothing else depends on the value: there is no CHECK constraint
on ``jobs.result_size_bytes`` and the result is never carried in a Redis
event payload.
"""

SMALLINT_MIN: Final[int] = -32768
"""Lower bound of the Postgres ``smallint`` domain."""

BIGINT_MAX: Final[int] = 2**63 - 1
"""Upper bound of the Postgres ``bigint`` domain.

The ``map_index`` record identity widens to ``bigint`` on all five
carriers via the POST migration; this is the activated upper bound the
engine resolves from the live schema once that migration commits.
"""

MAX_QUEUE_MAX_CONCURRENT: Final[int] = 10_000
"""Practical ceiling on a queue's ``max_concurrent`` leased-slot cap.

A cap IS its slot bucket: ``reservation_slots`` holds one row per slot, so
a cap of N materialises N rows in one statement and keeps them scanned by
the dispatch headroom fold and the Admin occupancy read. 10,000 slots keeps
that materialisation comfortably inside the leader's 1.75 s event-writer
statement timeout and the Admin UI's 5 s command timeout while staying far
past any real queue's fleet-wide leased-slot need; a queue that genuinely
needs more concurrent work than that belongs on ``NULL`` (unlimited) plus
per-actor and per-worker concurrency controls, which bound execution where
it is actually spent.

Persisted-state compatibility: a cap stored above this ceiling by an older
release keeps enforcing on every worker read unchanged — the ceiling is a
write-boundary, not a read-validation — and can be lowered to any value in
``1..10_000`` or cleared to unlimited through the normal operator seams.
"""

SMALLINT_MAX: Final[int] = 32767
"""Upper bound of the Postgres ``smallint`` domain.

``jobs.priority``, ``jobs.max_attempts`` and ``jobs.attempt`` are all
``smallint`` (``migrations/01.00.00_01_pre_initial.sql``). Every layer
that accepts one of those values from a caller refuses out-of-domain
input against these two constants, so the refusal cannot drift between
the client, the actor declaration and the backend boundary.
"""

MAX_ATTEMPTS_SMALLINT_CEILING: Final[int] = SMALLINT_MAX
"""The ``jobs.max_attempts`` column's domain ceiling."""

MAX_ENQUEUABLE_MAX_ATTEMPTS: Final[int] = MAX_ATTEMPTS_SMALLINT_CEILING - 1
"""Largest ``max_attempts`` a fresh enqueue or policy may carry.

One below the column ceiling, retained as a defensive margin: a row
parked at exactly the ceiling has no headroom for any statement that
needs to add one to a max_attempts-derived value. Rows can still legally
REACH the ceiling, a snooze arm's saturating increment parks a snoozed
job there, which is why the retry layer clamps row-stored values back
into this bound before reconstructing a policy.
"""


def _check_is_int(value: object, what: str) -> None:
    """Refuse a non-integer before any range comparison runs.

    The range guards below are reached from ``EnqueueArgs``, a plain
    dataclass with no runtime type enforcement, unlike ``RetryPolicy``,
    where pydantic coerces first. Without this, ``None`` raises a bare
    ``TypeError`` from the ``<`` comparison naming neither the field nor
    the expected type, and a float passes every range check and is stored
    for the driver to reject later. Both are the untyped-refusal shape the
    typed errors here exist to prevent.

    ``bool`` is excluded deliberately: it is an ``int`` subclass, so
    ``True`` would otherwise satisfy a ``>= 1`` bound and silently mean
    one attempt.
    """
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{what} must be an int, got {type(value).__name__}")


def check_priority_domain(value: int, *, what: str = "priority") -> None:
    """Refuse a ``priority`` outside the ``smallint`` column's domain.

    Shared by every layer that accepts a priority so the arithmetic is
    stated once: the client override, the actor declaration, and the
    enqueue-boundary struct all raise the same refusal for the same
    value. ``what`` names the caller's parameter, so the message points
    at the argument to fix rather than at a column in a driver
    traceback.
    """
    _check_is_int(value, what)
    if value < SMALLINT_MIN or value > SMALLINT_MAX:
        raise ValueError(
            f"{what} must fit smallint range ({SMALLINT_MIN}..{SMALLINT_MAX}), got {value}"
        )


#: The ``wf_priority`` stamp's integer grammar — the SQL face's regex.
#: The SQL face (the drain's fetch) applies THIS pattern; the Python face
#: (:func:`resolve_priority_stamp` below) parses with ``int()``, a STRICT
#: SUPERSET of this regex's accept set (``int()`` also accepts surrounding
#: whitespace, ``_`` separators, and non-ASCII digits). The two faces are
#: deliberately NOT the same accept set, and nothing compares them: the
#: Python resolution is the consumer's authority (the drain reads it first,
#: the SQL-computed column being only the fallback), so the SQL pattern may
#: narrow what the fallback sees but never widens the run's resolved stamp.
PRIORITY_STAMP_INT_PATTERN: Final[str] = r"^[+-]?[0-9]+$"


def resolve_priority_stamp(raw: object) -> int | None:
    """The ``wf_priority`` stamp's parse → domain-clamp → degrade
    cascade, stated once (every reader of the root's stamped override
    calls this).

    A stamp a hand-crafted row rendered unparseable (``int`` raises
    ``TypeError``/``ValueError``) or parseable but outside the
    ``smallint`` column's domain (``check_priority_domain``'s refusal,
    caught) degrades to no override — the declarations, or the column
    default, speak; a priority is an ordering hint, never a correctness
    input worth crashing the door on. ``None`` = no override stamped.
    """
    if raw is None:
        return None
    try:
        parsed = int(raw)  # type: ignore[call-overload]  # Why: the jsonb decode is text-or-None at runtime; the int() is the parse.
        check_priority_domain(parsed, what="the root's wf_priority stamp")
    except (TypeError, ValueError):
        return None
    return parsed


# Beyond 2**53 an IEEE-754 double cannot represent every integer: the
# neighbors alias, so a bound like 10**25 stored in a float column accepts
# 10**25 - 1 (measured). Any integral constraint past this magnitude on a
# float-typed payload field promises exactness the type cannot deliver.
FLOAT_EXACT_INTEGER_LIMIT = 2**53


def check_payload_float_constraints(model: object, *, what: str) -> None:
    """Refuse a payload model whose float fields carry integral constraints
    beyond the f64 exact-integer range.

    tors's constrained-bigint gate (the schema refuses rather than
    validating lossily) applied to the ``@actor`` boundary: a
    ``Field(ge=10**25)``-style float field silently aliases its neighbors
    (``model_validate`` accepts ``10**25 - 1`` and ``model_dump`` ships
    the aliased float to jsonb), so the constraint the author wrote is
    not the constraint the queue enforces. Decoration time is where the
    model is in hand and the fix is one edit away; at enqueue time the
    failure would surface as silently wrong data.

    Only float-typed fields with numeric comparison constraints are
    examined: ints are exact in json, and unconstrained floats promise no
    integer exactness.
    """
    import pydantic

    if not (isinstance(model, type) and issubclass(model, pydantic.BaseModel)):
        return
    for field_name, info in model.model_fields.items():
        annotation = info.annotation
        if annotation is None or not isinstance(annotation, type):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: FieldInfo.annotation is declared type[Any] but carries non-type annotations at runtime (generic aliases, literals); this guard is the gate's first filter.
            continue
        is_float = annotation is float or issubclass(annotation, float)
        if not is_float:
            continue
        for meta in info.metadata:
            for bound in (
                getattr(meta, "ge", None),
                getattr(meta, "gt", None),
                getattr(meta, "le", None),
                getattr(meta, "lt", None),
                getattr(meta, "multiple_of", None),
            ):
                if (
                    isinstance(bound, int)
                    and not isinstance(bound, bool)
                    and abs(bound) >= FLOAT_EXACT_INTEGER_LIMIT
                ):
                    raise ValueError(
                        f"{what}: payload field {field_name!r} is float-typed with "
                        f"an integral constraint {bound} at or beyond 2**53, where "
                        "f64 neighbors alias: the queue would enforce a bound the "
                        "type cannot represent exactly. Use an int field (exact in "
                        "json) or a constraint within the exact range."
                    )


def check_max_attempts_domain(value: int, *, what: str = "max_attempts") -> None:
    """Refuse a ``max_attempts`` outside the enqueuable range.

    Below one the job is dispatchable but can never complete, the first
    failure finds no budget left, so the value is refused rather than
    stored. Above :data:`MAX_ENQUEUABLE_MAX_ATTEMPTS` the column has no
    headroom left to raise the ceiling on a reclaim.
    """
    _check_is_int(value, what)
    if value < 1:
        raise ValueError(f"{what} must be >= 1, got {value}")
    if value > MAX_ENQUEUABLE_MAX_ATTEMPTS:
        raise ValueError(
            f"{what} must fit the smallint jobs.max_attempts column with one of "
            f"defensive headroom (<= {MAX_ENQUEUABLE_MAX_ATTEMPTS}), got {value}"
        )


BTREE_MAX_ITEM_BYTES: Final[int] = 2704
"""Postgres btree v4 maximum index-entry size, in bytes.

``nbtree``'s ``BTMaxItemSize``, roughly a third of an 8 KiB page. An INSERT
whose index entry exceeds it fails with ``index row size N exceeds btree
version 4 maximum 2704 for index ...``. This is the only real bound on
``idempotency_key``/``idempotency_scope``: the column is plain ``text`` with
no length CHECK, but the pair is covered by the composite unique index
``jobs_idempotency_scope_key_uniq (idempotency_scope, idempotency_key)``.
"""

MAX_IDEMPOTENCY_KEY_BYTES: Final[int] = 1024
"""Default cap on the UTF-8 byte length of ``idempotency_key``/``idempotency_scope``.

Bytes, not characters: :data:`BTREE_MAX_ITEM_BYTES` counts encoded bytes, so
a character cap either under-protects (a 4-bytes-per-character key) or
needlessly punishes the ASCII keys callers actually derive from URLs,
composite business keys and vendor continuation cursors.

Arithmetic, measured against a real Postgres (see
``tests/test_idempotency_key_bounds.py``): the index tuple carries 16 bytes
of its own, 1352 + 1352 incompressible bytes report ``index row size
2720``, so the largest safe symmetric pair is (2704 - 16) / 2 = 1344
bytes. The 1024 default leaves scope + key at 2064 bytes, well clear.

The check is on the *uncompressed* length deliberately: index tuples are
PGLZ-compressed, so a repetitive 8 KiB key does insert, but nothing an
application derives keys from is reliably compressible.

Operator-controlled via ``TaskQSettings.idempotency_key_max_bytes``
(``TASKQ_IDEMPOTENCY_KEY_MAX_BYTES``), whose ceiling is
:data:`IDEMPOTENCY_KEY_BYTES_CEILING`. The prior 256-*character* literal
(duplicated across ``client/_args.py`` and ``client/_jobs.py``) mapped to
nothing and pushed consumers into hashing their keys to fit.
"""

IDEMPOTENCY_KEY_BYTES_CEILING: Final[int] = 1300
"""Largest value ``idempotency_key_max_bytes`` accepts.

2 x 1300 = 2600 bytes of data plus the measured 16-byte index-tuple
overhead is 2616, under :data:`BTREE_MAX_ITEM_BYTES` with 88 bytes to spare
(the measured breaking point is 1344 per value). So no setting of this knob
can turn a valid enqueue into a raw ``index row size ... exceeds btree
version 4 maximum`` error from Postgres.
"""


ARCHIVE_COPY_WINDOW_LOCK_PURPOSE: Final[str] = "archive_copy_window"
"""Advisory-lock purpose naming the archive recovery-copy population window.

Two destructive windows share this lock so they can never overlap: the
Timescale disable's recovery-copy staging transaction (which drops a
leftover restore heap and CTAS-copies the live archive table into a fresh
``__restore`` heap, making a new parent-holding copy visible at its
commit) and each maintenance orphan-cleanup slice's discovery-to-delete
window (the shape read that enumerates extant copies through the guarded
DELETE). Without the exclusion, a copy staged between a slice's shape
read and its DELETE would be invisible to the slice's already-rendered
parent-existence guard, and a parent deleted from the live table right
after the staging captured it would lose its attempt even though the copy
still holds it. Both windows take the lock transaction-scoped and acquire
it before holding any table lock, so neither waits on the other while
holding anything, and the staging transaction's commit is the single
moment the copy becomes visible and the lock releases - no gap between
the two. Qualifying with the schema (via :func:`schema_lock_name`) keeps
schemas in one database independent, the same reason the leader-election
and sweep locks qualify."""


ARCHIVE_WRITER_WINDOW_LOCK_PURPOSE: Final[str] = "archive_writer_window"
"""Advisory-lock purpose naming the archive writer-versus-cleanup window.

Each maintenance orphan-cleanup slice holds this transaction-scoped lock
exclusively from before its first read through commit, and each ordinary
prune archive writer batch takes it shared as the first statement of its
bounded batch transaction (before its candidate fetch and before any table
lock). A re-archived parent therefore either commits before the slice's
window opens, so the slice's guarded DELETE sees it and spares the attempt,
or waits for the slice to commit instead of landing between the slice's
probe and its DELETE. The staging transaction never takes this lock, so
recovery-copy staging does not block archive writers; cleanup slices take
the copy-window lock first and this lock second, both before any table
lock, so the ordering is acyclic. The contract is cooperative: direct-SQL
writers and archive writers from older versions do not take this advisory
lock, the same boundary the recovery-copy staging window carries. Qualify
with the schema via :func:`schema_lock_name` for the same per-schema
isolation the copy window and leader locks use."""


def schema_lock_name(purpose: str, schema: str) -> str:
    """Schema-qualified advisory-lock name: ``taskq:{purpose}:{schema}``.

    Advisory locks live in a per-database namespace, so a bare
    ``taskq:{purpose}`` is shared by every schema in the database, two
    schemas in one database then serialize, or worse: the loser of a
    leader election never runs its sweeps while dispatch (not leader-gated)
    keeps flowing, so the fleet reports healthy while scheduled work stops
    moving. Qualifying with the schema gives each schema its own lock. This
    is the lock-side twin of the per-schema NOTIFY channel naming and
    follows the same purpose-then-schema ordering as the unique-for lock
    keys built in the enqueue path.

    Upgrade discipline: the qualified names replace the unqualified ones
    outright, a mixed old/new fleet holds different names and can both act
    as leader of the same schema (sweeps stay row-safe under
    ``FOR UPDATE SKIP LOCKED``; cron gains a double-fire window because its
    lock is what serialises ticks). Adopt by restarting the fleet onto the
    new release rather than rolling it; the window is the deploy, not the
    steady state.
    """
    return f"taskq:{purpose}:{schema}"


PG_MAX_IDENTIFIER_BYTES: Final[int] = 63
"""NAMEDATALEN - 1: the longest identifier Postgres keeps intact.

``LISTEN`` takes its channel as an identifier and silently truncates a
longer one (a NOTICE, not an error), while ``pg_notify`` takes text and
raises ``22023 channel name too long``, so an over-long channel name
splits the two halves of one conversation: the listener subscribes to a
truncated name and the notifier either errors or addresses the full one.
"""

SCHEMA_CHANNEL_TAG_HEX_LEN: Final[int] = 10
"""Hex digits of ``sha224(schema)`` that identify the schema inside every
NOTIFY channel name (:func:`schema_channel_tag`). Ten digits (40 bits) keep
the widest channel, the per-worker one, which also carries a 36-char uuid
, under :data:`PG_MAX_IDENTIFIER_BYTES` with room to spare, while a chance
collision between two schemas of one database needs on the order of a
million schemas. The SQL twin in the wake trigger (migration
``01.00.14_01``) takes the same prefix of the same digest, and the two are
pinned equal end to end by ``tests/test_notify_channel_length.py``."""

WAKE_CHANNEL_FMT: Final[str] = "taskq_wake_{schema_tag}"
"""Format template for the wake-channel name.

``{schema_tag}`` is :func:`schema_channel_tag`, never the schema name
itself: a channel that interpolated the schema overflowed the identifier
limit for long schemas (see :data:`PG_MAX_IDENTIFIER_BYTES`), and the
per-worker channel did so from a 14-character schema on.
"""

EVENTS_CHANNEL_FMT: Final[str] = "taskq_events_{schema_tag}"
"""Format template for the fleet-wide worker-events channel.

All workers in a schema subscribe to this channel.  Each NOTIFY payload
is a JSON object with a ``"type"`` discriminator field so receivers can
route to the appropriate handler without dedicated per-event channels.
"""

WORKER_CHANNEL_FMT: Final[str] = "taskq_worker_{schema_tag}_{worker_id}"
"""Format template for the per-worker events channel.

Only the target worker subscribes, so no payload filtering is needed.
Uses the same JSON payload format as EVENTS_CHANNEL_FMT.
"""

PROGRESS_CHANNEL_FMT: Final[str] = "taskq:{schema_tag}:progress:{job_id}"
"""Format template for the per-job progress channel."""

PROGRESS_GLOBAL_CHANNEL_FMT: Final[str] = "taskq:{schema_tag}:progress"
"""Format template for the schema-wide progress fanout channel."""

PROGRESS_ROOT_CHANNEL_FMT: Final[str] = "taskq:{schema_tag}:tree:{root_job_id}"
"""Format template for the per-root-tree progress channel.

A fan-out tree's descendants publish here beside their own per-job channel
(``taskq:{schema_tag}:progress:{job_id}``), so one subscriber watching the
root receives the whole tree's events without subscribing to an unbounded
set of child channels. At 58 bytes with the widest (36-character) UUID it
is inside :data:`PG_MAX_IDENTIFIER_BYTES`, and :func:`check_channels_fit`
holds that for every schema."""

CRON_COMMIT_GATE_CHANNEL_FMT: Final[str] = "taskq_cron_commit_{schema_tag}"
"""Format template for the cron tick's self-addressed commit-gate channel
(see ``taskq.worker.cron_loop``). Schema-tagged like every other channel:
channels share one database-wide namespace, so two schemas' cron sessions
in one database would otherwise hear each other's commit signals.
"""

LEADER_WAKE_CHANNEL_FMT: Final[str] = "taskq_leader_wake_{schema_tag}"
"""Format template for the leadership wake channel.

The resigning leader broadcasts the vacancy here AFTER its resign DELETE
has committed, and every follower's election loop wakes on it to re-run
the fenced elect immediately instead of waiting out the heartbeat tick.
The wake is a HINT, never the authority: the lease row and the fence stay
the truth, and a follower that misses the wake (a dropped proxy, a
disabled listener, a killed leader that can notify no one) simply keeps
today's tick cadence, so the crash bound never regresses. Schema-tagged
like every other channel: channels share one database-wide namespace.
"""

WF_EMIT_CAPACITY_CHANNEL_FMT: Final[str] = "taskq_wf_emit_capacity_{schema_tag}"
"""Format template for the emit-capacity channel.

The threshold-crossing notification channel: a terminal/park event
that created a durable promotion intent issues one schema-tagged
``pg_notify`` here in the same transaction. The notification is only an
accelerator — durable intents are the promotion-scheduling authority — and
the listener side arms the leader's drain event, never the drain itself.
Schema-tagged like every other channel: channels share one database-wide
namespace.
"""

QUEUE_CONTROL_CHANNEL_FMT: Final[str] = "taskq_qctrl_{schema_tag}"
"""Format template for the queue-control channel.

Every queue-configuration change (pause, resume, mode, concurrency cap)
notifies here, with the queue name as the payload, so a worker can drop its
cached queue state and wake exactly the subscribers that poll that queue.
Deliberately NOT the fleet events channel: the admin SSE route renders every
payload on that channel to browsers as a ``state_change`` event.
Schema-tagged like every other channel: channels share one database-wide
namespace. The SQL twin in the queue-control trigger (migration
``01.00.49_02``) derives the same tag from ``TG_TABLE_SCHEMA``.
"""

LEADER_RESIGNED_EVENT: Final[str] = "leader_resigned"
"""The ``"type"`` discriminator of the leadership wake payload, the same
JSON ``{"type": ...}`` convention the events channels carry. Receivers
drop every other kind (future events may share the channel), their own
echo, and anything unparseable."""


_IDENT_RE = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*\Z")
r"""SQL identifier validator (schema names, table/column names).

``\A``/``\Z``, not ``^``/``$``: Python's ``$`` also matches immediately BEFORE
a trailing newline, so ``"taskq\n"`` satisfied ``^...$`` and passed validation.
Only a single trailing newline slipped through -- ``"taskq\nDROP TABLE x"`` was
always rejected, because the rest of the string still has to match the charset,
which admits no whitespace.

Not an injection path, and it was not one before: every interpolation site
double-quotes the validated value, and a newline is legal inside a quoted
identifier, so ``"taskq\n"`` would address a schema literally named
``taskq<newline>`` rather than escaping the quotes. The value of the fix is that
this is the canonical identifier validator reused across a dozen modules (and
re-implemented by at least one downstream consumer), so it should mean exactly
what it appears to mean.
"""


def require_schema(schema: str) -> str:
    """Return *schema* after validating it as a SQL identifier.

    The single shared guard behind every schema-identifier check: raises
    :class:`ValueError` on anything that does not match :data:`_IDENT_RE`,
    before the name is interpolated into SQL.
    """
    if not _IDENT_RE.match(schema):
        raise ValueError(f"invalid schema identifier: {schema!r}")
    return schema


def validate_acquire_timeout(acquire_timeout: float) -> None:
    """Reject a timeout that cannot bound a pool checkout.

    ``acquire_timeout`` is forwarded to asyncpg's pool acquire and to
    schedule-write checkout bounds; ``bool``, non-finite values, and
    non-positive numbers would disable or invert that bound, so all raise
    ``ValueError`` before any pool or SQL work begins.
    """
    if (
        isinstance(acquire_timeout, bool)
        or not math.isfinite(acquire_timeout)
        or acquire_timeout <= 0
    ):
        raise ValueError(
            f"acquire_timeout must be a positive finite number, got {acquire_timeout!r}"
        )


def validate_positive(name: str, value: int) -> None:
    """Reject a non-positive integer bound at the typed boundary, pre-SQL.

    The shared guard behind every bounded-batch size and timeout: ``LIMIT 0``
    is a legal rowless query, a silent drain stall that looks like "nothing to
    do" to every caller and metric; a negative ``LIMIT`` *parameter* is a
    server-side data error (SQLSTATE 2201W) that the transient-error
    classification deliberately excludes, so it burns the unexpected-error
    budget instead of being caught where it belongs; and a zero timeout
    disables the bound outright. ``bool`` is rejected via :func:`_check_is_int`
    so ``True``/``False`` cannot pass as ``1``/``0``. All are caller
    configuration bugs and get a loud ValueError before any SQL runs.
    """
    _check_is_int(value, name)
    if value < 1:
        raise ValueError(f"{name} must be >= 1, got {value}")


_KEYED_KEY_RE = re.compile(r"\A[A-Za-z0-9_\-:.]+\Z")
"""Character set for keyed-ref name components (``base_name`` and ``key``).

Both segments of the concrete name ``f"{base_name}:{key}"`` flow into Redis
key names and PG text columns, this regex prevents control characters,
spaces, slashes, and other metacharacters from reaching storage.  Mirrors
the ``_IDENT_RE`` approach for schema identifiers, including the
``\\A``/``\\Z`` anchoring: ``$`` also matches immediately before a trailing
newline, so ``"key\\n"`` satisfied ``^...$``.
"""

_MAX_KEYED_KEY_LEN = 255
"""Maximum length (chars) for keyed-ref name components (``base_name`` and ``key``).

Bounds storage growth from attacker-controlled keys and base names, the
same rationale as the character regex above.
"""

WF_LOOP_ESCALATION_STEP_KEY: Final[str] = "loop.escalation"
"""The workflow LOOP's registered ESCALATION step key (the outbox's
``consumer_step_key`` for every ``on_exhausted="escalate"`` loop).

Lives HERE — the cross-cutting constants home — because TWO layers read
it and neither may import the other: the workflow loop machinery
(``taskq.workflows.api._loop``, which registers the step's body and
addresses the outbox row) and the BACKEND's dispatch-fence templates
(``taskq.backend._dispatch_sql``), whose terminal-flow leg carries the
ESCALATION-KIND exemption — the one workflow row a TERMINAL flow's
dispatch fence still admits (a flow's death must not orphan its
pages-a-human duty). Backend must not import workflows (the import
law), so the fence substitutes this constant as a token; the two
faces cannot drift.
"""

WF_CANCEL_METADATA_KEY: Final[str] = "wf_cancel"
"""The ``jobs.metadata`` key an operator's workflow-run cancel stamps onto
the run's root and every node row it targets (``CANCEL_ROOT_SQL_TEMPLATE`` /
``CANCEL_NODES_SQL_TEMPLATE`` in ``taskq.workflows.api._sql_runner``).

Lives HERE — the cross-cutting constants home — because two layers that may
not import each other read it: the workflow engine writes the record
(``taskq.workflows.api._runner_exit``, which bounds and redacts the
operator-supplied strings before they reach the jsonb bind) and the
BACKEND's cancel poll (``taskq.backend._sql.POLL_CANCEL_FLAGS_SQL``) reads
it so the holding worker can stamp the run's ``cancel_reason`` /
``cancel_principal`` onto the live attempt. No schema migration carries it:
the record rides ``metadata``, a free-form jsonb document.
"""

WF_CANCEL_REASON_KEY: Final[str] = "reason"
"""The operator's reason inside :data:`WF_CANCEL_METADATA_KEY` (bounded and
control-escaped by ``taskq.audit.bound_reason`` before it is stored)."""

WF_ON_TERMINAL_PENDING_KEY: Final[str] = "wf_on_terminal_pending"
"""The ``jobs.metadata`` marker on a terminal workflow ROOT whose run-level
hook (``on_terminal``) has not yet written its durable outbox intent.

Lives HERE — the cross-cutting constants home — because three layers read it
and the two outside the workflows package may not import it: the settlement
seam writes and strips it (``taskq.workflows._effects``), the retention
pruner's hold-back CTE tests it (``taskq.worker._leader_shared``) so an
unsettled run's evidence survives until its durable intent exists, and the
backlog gauge counts it (``taskq.worker._leader_sweeps``). A rename that
reached only the writer would silently stop holding those roots and read a
zero backlog, so both SQL readers build their jsonb containment literal from
this one key.
"""

WF_CANCEL_PRINCIPAL_KEY: Final[str] = "principal"
"""The operator's principal inside :data:`WF_CANCEL_METADATA_KEY` (resolved
and redacted through ``taskq.audit.principal_subject`` before it is
stored)."""

ROOT_JOB_ID_METADATA_KEY: Final[str] = "root_job_id"
"""The ``jobs.metadata`` key carrying the root ancestor of a fan-out tree.

The enqueue boundary strips any caller-supplied value
(:func:`taskq.client._args.build_enqueue_args`) and stamps its own from the
enqueuing job's ambient root context, so the value is the library's word
and not the caller's. A row carrying ``parent_id`` without a canonically
rendered UUID marker predates the stamp;
:func:`taskq.client._enqueuer.resolve_job_lineage` refuses to guess its root
from ``parent_id`` rather than fabricate one.
"""

QUEUE_CONCURRENCY_PREFIX: Final[str] = "taskq:global:queue:"
"""Reserved namespace for fleet-wide per-queue concurrency cap reservations.

Primitives whose name starts with this prefix are internal to TaskQ's
queue-cap bootstrap path and must be registered via
``RateLimitRegistry.register_queue_cap_reservation``, not via the public
``RateLimitRegistry.register`` (which rejects prefixed names to prevent
accidental or malicious shadowing of an internal queue cap). Keyed refs
must never derive concrete names into this namespace either, see the
``base_name`` validators in ``taskq.ratelimit.refs``.

Lives here (rather than in ``ratelimit.registry``) because
``ratelimit.refs`` must reference it in its validators, and ``refs`` is
imported BY ``registry``, defining it in ``registry`` would be circular.
"""

QUEUE_PARTITION_CONCURRENCY_PREFIX: Final[str] = "taskq:global:partition:"
"""Reserved namespace for per-partition concurrency reservations.

A round-robin queue's tenant budget is enforced by leased slots in
``reservation_slots``, one bucket per ``(queue, fairness key)`` partition,
named ``f"{QUEUE_PARTITION_CONCURRENCY_PREFIX}{queue}:{digest}"``. The
namespace is dynamic (a bucket appears the first time a partition is
admitted), so it is deliberately excluded from static bootstrap
materialization and tracked under its own cardinality budget.

Partition reservations are created only by the admission path, never by a
user-declared ref: a keyed ref or a public ``register()`` call landing here
would let one tenant's key namespace collide with another partition's
bucket, or with a queue's cap. :func:`base_name_collides_with_reserved_prefix`
rejects the base names that would always land inside it.
"""

_RESERVED_RESERVATION_PREFIXES: Final[tuple[str, ...]] = (
    QUEUE_CONCURRENCY_PREFIX,
    QUEUE_PARTITION_CONCURRENCY_PREFIX,
)
"""Every internal reservation namespace, per-queue caps and per-partition budgets."""

FAIRNESS_KEY_NULL_PARTITION: Final[str] = "__null__"
"""The fairness key a row with no key of its own is bucketed under.

Byte-identical to the literal the dispatch SQL's
``COALESCE(fairness_key, '__null__')`` grouping uses, so a row claimed as
unkeyed lands in the same partition here as it does there. A row that
declares ``'__null__'`` explicitly deliberately shares that one partition.
"""

QUEUE_PARTITION_DIGEST_LOG_CHARS: Final[int] = 12
"""Digest prefix an operator-facing log line may carry.

Long enough for an operator to correlate two log lines about one partition
without logging the raw key. This is a bounded correlation aid, not a defence
against an operator who already knows the candidate tenant identifiers."""


def normalize_fairness_key(fairness_key: str | None) -> str:
    """The canonical partition identity of *fairness_key*.

    ``None`` folds onto :data:`FAIRNESS_KEY_NULL_PARTITION`; every other value
    (including that same literal) is taken as it is, case-sensitively. One
    definition, so the ref the admission path builds and the bucket name it
    resolves to cannot normalize differently.
    """
    return FAIRNESS_KEY_NULL_PARTITION if fairness_key is None else fairness_key


def queue_partition_bucket_name(queue: str, normalized_fairness_key: str) -> str:
    """The reservation bucket name for one ``(queue, fairness key)`` partition.

    ``f"{QUEUE_PARTITION_CONCURRENCY_PREFIX}{queue}:{sha256(key)}"``. Queue names
    cannot contain ``:``, so the fourth ``:``-separated segment is the queue
    (``split_part(bucket_name, ':', 4)`` in SQL), and the raw fairness key never
    appears in a bucket name, a log line, or a metric label. The digest is over
    the key's UTF-8 bytes, which is what makes a long or non-ASCII key safe:
    every bucket name is the same bounded length whatever the key.

    Lives here rather than beside the queue-cap naming helper in
    ``ratelimit.registry`` because ``ratelimit.reservation``'s slot-sync
    statement needs the inverse (see :func:`queue_partition_queue_of`) and
    cannot import the registry it feeds.
    """
    digest = hashlib.sha256(normalized_fairness_key.encode("utf-8")).hexdigest()
    return f"{QUEUE_PARTITION_CONCURRENCY_PREFIX}{queue}:{digest}"


def queue_partition_queue_of(bucket_name: str) -> str | None:
    """The queue a partition bucket belongs to, or ``None`` for any other bucket.

    The inverse of :func:`queue_partition_bucket_name`. ``None`` for every
    bucket outside the partition namespace (a queue cap, a static or keyed
    reservation), which is what lets one admission path branch on the bucket
    kind without a second table of names.
    """
    if not bucket_name.startswith(QUEUE_PARTITION_CONCURRENCY_PREFIX):
        return None
    queue = bucket_name[len(QUEUE_PARTITION_CONCURRENCY_PREFIX) :].split(":", 1)[0]
    return queue or None


def queue_partition_digest(
    bucket_name: str, *, limit: int = QUEUE_PARTITION_DIGEST_LOG_CHARS
) -> str | None:
    """The truncated fairness-key digest of a partition bucket, or ``None``.

    Whatever an operator-facing line about a partition may carry in place of
    the raw key: a bounded digest prefix for correlating related lines.
    """
    if queue_partition_queue_of(bucket_name) is None:
        return None
    digest = bucket_name.rsplit(":", 1)[-1]
    return digest[:limit]


def base_name_collides_with_reserved_prefix(base_name: str) -> bool:
    """True if a keyed ref's ``f"{base_name}:{key}"`` names always land in a
    reserved internal reservation namespace.

    The namespaces are :data:`QUEUE_CONCURRENCY_PREFIX` (fleet-wide queue
    caps) and :data:`QUEUE_PARTITION_CONCURRENCY_PREFIX` (per-partition tenant
    budgets). The concrete name is ``f"{base_name}:{key}"``; every such name
    starts with a reserved prefix exactly when ``base_name`` itself starts with
    the prefix (e.g. ``"taskq:global:queue:x"``) or equals it minus the
    trailing colon (``"taskq:global:queue"``, the ``":"`` separator then
    completes the prefix for any key). Both are rejected at ref-construction
    time so the collision surfaces at startup instead of as a per-job
    ``ValueError`` from the ``register()`` prefix guard.

    A shallower ``base_name`` sharing segments with a prefix (e.g.
    ``"taskq:global"``) only collides when the *key* completes the remaining
    segments (key ``"queue:x"`` → concrete ``"taskq:global:queue:x"``). Those
    per-job dynamic values cannot be rejected at construction, so this helper
    deliberately answers only the base-name forms that always collide.
    """
    return any(
        base_name.startswith(prefix) or f"{base_name}:" == prefix
        for prefix in _RESERVED_RESERVATION_PREFIXES
    )


def quote_ident(identifier: str) -> str:
    """Return *identifier* safely wrapped in double-quotes for SQL interpolation.

    Validates against canonical identifier regex before quoting.
    """
    if not _IDENT_RE.match(identifier):
        raise ValueError(f"invalid SQL identifier: {identifier!r}")
    return f'"{identifier}"'


def schema_channel_tag(schema: str) -> str:
    """The fixed-width token that stands for *schema* in every NOTIFY channel.

    The first :data:`SCHEMA_CHANNEL_TAG_HEX_LEN` hex digits of
    ``sha224(schema)``. A hash rather than the name because channels are
    identifiers bounded by :data:`PG_MAX_IDENTIFIER_BYTES` while the
    schema name alone may be that long; a fixed-width tag makes every
    channel's length independent of the schema, so there is no schema
    length at which one channel silently stops matching its listener.
    The tag is computed over the exact text of the name, quoted schema
    identifiers are case-sensitive, so ``Taskq`` and ``taskq`` are distinct
    schemas with distinct tags. The wake trigger derives the same tag in
    SQL from ``TG_TABLE_SCHEMA`` (``left(encode(sha224(...), 'hex'), 10)``).

    Validates *schema* against the same identifier regex used by the
    migration runner. Raises :class:`ValueError` on invalid input.
    """
    require_schema(schema)
    # _IDENT_RE admits ASCII only, so the encoding cannot change the digest.
    digest = hashlib.sha224(schema.encode("ascii")).hexdigest()
    return digest[:SCHEMA_CHANNEL_TAG_HEX_LEN]


def _bounded_channel(name: str, *, schema: str) -> str:
    """*name*, or a :class:`ValueError` when it would not survive ``LISTEN``.

    Every derived channel passes through here, so a template edit or an
    over-long interpolated id fails where the name is built rather than
    as a listener that silently hears nothing.
    """
    if len(name.encode()) > PG_MAX_IDENTIFIER_BYTES:
        raise ValueError(
            f"NOTIFY channel {name!r} for schema {schema!r} is "
            f"{len(name.encode())} bytes; Postgres keeps at most "
            f"{PG_MAX_IDENTIFIER_BYTES} (LISTEN would truncate it and "
            "pg_notify would reject it)"
        )
    return name


def wake_channel(schema: str) -> str:
    """Return the wake-channel name for *schema*.

    Raises :class:`ValueError` on an invalid schema identifier.
    """
    return _bounded_channel(
        WAKE_CHANNEL_FMT.format(schema_tag=schema_channel_tag(schema)), schema=schema
    )


def wf_emit_capacity_channel(schema: str) -> str:
    """Return the emit-capacity channel name for *schema*.

    The threshold-crossing notification channel: a terminal/park event that
    created a durable promotion intent issues one schema-tagged ``pg_notify``
    here in the same transaction. The notification is only an accelerator —
    durable intents are the promotion-scheduling authority — and the
    listener side arms the leader's drain event, never the drain itself.

    Raises :class:`ValueError` on an invalid schema identifier.
    """
    return _bounded_channel(
        WF_EMIT_CAPACITY_CHANNEL_FMT.format(schema_tag=schema_channel_tag(schema)),
        schema=schema,
    )


def events_channel(schema: str) -> str:
    """Return the fleet-wide events channel name for *schema*.

    All workers in the schema subscribe to this channel.  The NOTIFY
    payload is a JSON object with a ``"type"`` discriminator so workers
    can route without dedicated per-event channels.  Workers filter on
    the ``"worker_id"`` field where relevant.

    Raises :class:`ValueError` on invalid schema identifier.
    """
    return _bounded_channel(
        EVENTS_CHANNEL_FMT.format(schema_tag=schema_channel_tag(schema)), schema=schema
    )


def worker_channel(schema: str, worker_id: str) -> str:
    """Return the per-worker events channel name for *schema* and *worker_id*.

    Only the worker with *worker_id* subscribes to this channel, so no
    payload filtering is needed.  Uses the same JSON payload format as the
    fleet-wide events channel.

    Raises :class:`ValueError` on invalid schema identifier.
    """
    return _bounded_channel(
        WORKER_CHANNEL_FMT.format(schema_tag=schema_channel_tag(schema), worker_id=worker_id),
        schema=schema,
    )


def progress_channel(schema: str, job_id: UUID | str) -> str:
    """Return the per-job progress channel name for *schema* and *job_id*.

    Workers publish :class:`~taskq.progress.ProgressEvent` JSON to this
    channel; SSE consumers subscribe per job_id.

    Raises :class:`ValueError` on invalid schema identifier.
    """
    return _bounded_channel(
        PROGRESS_CHANNEL_FMT.format(schema_tag=schema_channel_tag(schema), job_id=job_id),
        schema=schema,
    )


def progress_root_channel(schema: str, root_job_id: UUID | str) -> str:
    """Return the per-root-tree progress channel for *schema* and *root_job_id*.

    Every descendant of the root publishes its progress and state-change
    events here beside its own per-job channel, so a subscriber watching the
    root's tree needs one subscription and each event costs O(1) publishes.
    The root id is opaque text in the channel exactly as
    :func:`progress_channel` treats a job id.

    Raises :class:`ValueError` on invalid schema identifier.
    """
    return _bounded_channel(
        PROGRESS_ROOT_CHANNEL_FMT.format(
            schema_tag=schema_channel_tag(schema), root_job_id=root_job_id
        ),
        schema=schema,
    )


def progress_global_channel(schema: str) -> str:
    """Return the schema-wide progress fanout channel name for *schema*.

    All progress events for the schema are also published here so that a
    single subscriber can receive updates for every job.

    Raises :class:`ValueError` on invalid schema identifier.
    """
    return _bounded_channel(
        PROGRESS_GLOBAL_CHANNEL_FMT.format(schema_tag=schema_channel_tag(schema)), schema=schema
    )


def cron_commit_gate_channel(schema: str) -> str:
    """Return the cron tick's self-addressed commit-gate channel for *schema*.

    Raises :class:`ValueError` on invalid schema identifier.
    """
    return _bounded_channel(
        CRON_COMMIT_GATE_CHANNEL_FMT.format(schema_tag=schema_channel_tag(schema)), schema=schema
    )


def queue_control_channel(schema: str) -> str:
    """Return the queue-control channel for *schema*.

    Every worker subscribes on its existing notify connection, so a pause
    invalidates its cached queue state and a resume wakes the subscribers
    that poll the resumed queue without waiting out the poll interval.
    Raises :class:`ValueError` on an invalid schema identifier.
    """
    return _bounded_channel(
        QUEUE_CONTROL_CHANNEL_FMT.format(schema_tag=schema_channel_tag(schema)), schema=schema
    )


def leader_wake_channel(schema: str) -> str:
    """Return the leadership wake channel for *schema*.

    Every worker subscribes; the resigning leader emits the vacancy
    broadcast here. Raises :class:`ValueError` on invalid schema identifier.
    """
    return _bounded_channel(
        LEADER_WAKE_CHANNEL_FMT.format(schema_tag=schema_channel_tag(schema)), schema=schema
    )


#: The trash name suffix the hypertable swap's rename gives the retired
#: hypertable (``ALTER TABLE ... RENAME TO``): metadata-only and instant, and
#: the moment the rows exist in two places. The trash survives, twin-verified,
#: until the swap's last statement, so no crash order strands rows in a
#: table whose only copy is about to be destroyed.
_TRASH_SUFFIX: Final[str] = "__hypertable_trash"

#: The restore-heap suffix the swap stages its verified row copy under before
#: renaming the hypertable aside. Shared by the swap, crash convergence, the
#: archive orphan census, and the maintenance orphan cleanup's parent
#: population so the relation set cannot drift.
_RESTORE_SUFFIX: Final[str] = "__restore"

#: The widest ``str(uuid.UUID)`` (36 chars), the probe id
#: :func:`check_channels_fit` interpolates where a channel carries one.
_WIDEST_UUID_TEXT: Final[str] = "ffffffff-ffff-ffff-ffff-ffffffffffff"


def check_channels_fit(schema: str) -> None:
    """Derive every channel for *schema* so an over-long one fails at load.

    Called by the settings validator: the channels are fixed-width by
    construction, so this is the guard that a template edit cannot quietly
    reintroduce a schema length at which listeners and notifiers disagree.
    Raises :class:`ValueError` naming the offending channel.
    """
    wake_channel(schema)
    events_channel(schema)
    worker_channel(schema, _WIDEST_UUID_TEXT)
    progress_channel(schema, _WIDEST_UUID_TEXT)
    progress_root_channel(schema, _WIDEST_UUID_TEXT)
    progress_global_channel(schema)
    cron_commit_gate_channel(schema)
    leader_wake_channel(schema)
    queue_control_channel(schema)
