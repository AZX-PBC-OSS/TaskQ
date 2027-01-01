# TimescaleDB hypertables

TaskQ keeps its retention tables in plain Postgres by default: `job_events`,
`jobs_archive`, and `job_attempts_archive`. Row-level sweeps delete old rows in
bounded batches.

On a server with the TimescaleDB extension, TaskQ can convert those three
tables into hypertables and, under the full Timescale license, add columnstore
compression and policy-driven chunk drops. The feature is opt-in with
`TASKQ_TIMESCALEDB_HYPERTABLES=true`.

Vanilla Postgres remains fully supported and is the default. Nothing on this
page is required to run TaskQ.

## Choose a storage mode

TaskQ detects the mode from the connected server, never from settings:

| Mode | Detection | Capabilities |
|---|---|---|
| `vanilla` | no extension installed | plain tables, row-level retention |
| `timescale-apache` | extension installed, license `apache` | hypertables, row-level retention; no compression, no retention policies |
| `timescale-tsl` | extension installed, license `timescale` or `tsl` | hypertables, columnstore on the archives, policy-driven chunk drops |

`taskq.timescale.detect_storage_mode(conn)` performs the detection, and
`taskq doctor` reports the mode as its first finding.

What to choose:

- **Azure managed Postgres with TimescaleDB:** run vanilla. Azure offers the
  Apache license only, so compression and policies are unavailable, and
  measured reads favor vanilla once the archive page-keyset index exists.
  Apache mode is useful as an upgrade path: a later TSL-capable deployment can
  adopt the full policy and columnstore set in place.
- **Self-hosted with the Timescale license at scale:** the columnstore and
  chunk-drop retention pay for their operational surface on large archives.
  Below roughly 10000 archive rows, vanilla is simpler.
- **Everything else:** vanilla. Start there.

Two facts about the matrix:

- `timescale-apache` and `vanilla` run the same row-level expiry clock
  (`expire_at`) and the same prune watermark, and both delete expired parents
  together with their archived attempts in bounded batches. The structural
  difference is the dropped `job_attempts_archive` foreign key on the
  converted schema, which is why the expiry sweep deletes those attempts
  explicitly and runs a bounded orphan-attempt cleanup pass.
- The mode summaries in `taskq doctor` and this table come from the same code,
  so they change together.

## Enable it

The flag is read only by the `taskq migrate up` deploy step. Workers and
clients never consult it.

| Setting | Default | Meaning |
|---|---|---|
| `TASKQ_TIMESCALEDB_HYPERTABLES` | `false` | convert the retention tables and register the policies the server supports |

On `timescale-tsl`, the deploy step converts all three tables and registers
retention and compression policies. On `timescale-apache`, it converts the
tables and registers nothing, because the server refuses both APIs; the skip is
reported in `HypertableReport.policies_skipped` and logged as
`hypertable-policy-registration-skipped`. On `vanilla`, it refuses with
`TimescaleDBUnavailableError`.

### Azure Database for PostgreSQL Flexible Server

1. Add `timescaledb` to the `azure.extensions` server parameter and create the
   extension once:

   ```sql
   CREATE EXTENSION IF NOT EXISTS timescaledb;
   ```

2. Set `TASKQ_TIMESCALEDB_HYPERTABLES=true` for the deploy step, alongside the
   retention settings the conversion derives from
   (`TASKQ_ARCHIVE_RETENTION_PERIOD`, `TASKQ_EVENT_RETENTION_PERIOD`).
3. Run `taskq migrate up`. The conversion runs under the migration advisory
   lock after pending migrations apply.

### Local development

```sh
docker run -d --name taskq-timescale -p 5432:5432 \
  -e POSTGRES_USER=taskq -e POSTGRES_PASSWORD=taskq -e POSTGRES_DB=taskq \
  timescale/timescaledb:2.32.1-pg18
```

The image preloads the extension:

```sh
TASKQ_TIMESCALEDB_HYPERTABLES=true taskq migrate up
```

## What the conversion does

| Table | Partition column | Uniqueness | Retention from |
|---|---|---|---|
| `job_events` | `occurred_at` | `UNIQUE (id, occurred_at)` | `event_retention_period` |
| `jobs_archive` | `finished_at` | `UNIQUE (id, finished_at)` | `archive_retention_period` |
| `job_attempts_archive` | `started_at` | `UNIQUE (job_id, attempt, started_at)` | `archive_retention_period` |

Chunk intervals derive from retention as `retention / 4`, clamped to between 1
and 30 days, so a retention window spans a few chunks and a chunk drop stays
bounded.

The conversion is setup-time, idempotent DDL outside the checksummed migration
ledger. Re-running a deploy converges the schema. A changed chunk interval is
re-asserted for future chunks only; existing chunks keep the interval they were
created with. Each table-conversion metadata statement is retried on
PostgreSQL deadlocks (`40P01`) up to three attempts with backoff, logging
`timescale-ddl-deadlock-retry`; the archive foreign-key drop pre-locks
`jobs_archive` before `job_attempts_archive` in `ACCESS EXCLUSIVE` mode. During
`job_events` conversion, `create_hypertable(..., migrate_data => TRUE)`
acquires `ShareRowExclusiveLock` on the outbound foreign-key parent `jobs` and
holds it until commit across the data copy, conflicting with `ROW EXCLUSIVE`
job writes; converting `job_events` therefore also requires the maintenance
window.

A hypertable requires the partition column in every unique constraint, so
`jobs_archive`'s primary key becomes `UNIQUE (id, finished_at)`. The
archive-once guarantee is enforced by an explicit `NOT EXISTS` guard in the
archive write instead. The same guard runs on vanilla Postgres, so the prune's
behavior is identical in both modes. One edge: a chunk drop can remove the
archive row that the guard uses as its witness. That is the trade for chunk
retention.

### The NULL `finished_at` refusal

`jobs_archive.finished_at` is nullable in the vanilla schema. TimescaleDB
cannot convert a table whose partition column holds NULLs, and a mid-conversion
failure would leave a half-converted schema.

Before any DDL, the enable path counts NULL `finished_at` rows and refuses:

```text
"taskq".jobs_archive holds 2 row(s) whose finished_at is NULL
```

The message gives both remedies:

```sql
UPDATE "taskq".jobs_archive SET finished_at = archived_at WHERE finished_at IS NULL;
-- or
DELETE FROM "taskq".jobs_archive WHERE finished_at IS NULL;
```

Complete the rows or discard them, then re-run `taskq migrate up`. The
conversion never invents a finish time and never deletes rows itself.

TaskQ writers cannot produce a NULL `finished_at`: every terminal path stamps
it, and the prune's candidate and re-read predicates require it. The rows come
from old version skew or direct SQL. The check runs on every deploy but only
scans while the table is still vanilla.

The check is a point-in-time gate, not a lock. Run the enabling deploy with
no direct writers against the schema, as the primary-key window already
requires.

## The columnstore

`timescale-tsl` only. The two archive tables move to the columnstore;
`job_events` stays rowstore by measurement. Under `timescale-apache`, every
compression API raises `FeatureNotSupportedError`, so this section does not
apply.

The deploy step registers a compression policy per archive table with
`compress_after` derived from the retention settings. Compressed chunks
decompress transparently on read, so the re-archive guard and the restore path
work unchanged.

## Retention under policies

`timescale-tsl` only. In Apache and vanilla modes, row-level sweeps own all
retention: batch deletes, exact `expire_at`, and the event-prune watermark.

Under TSL, Timescale background workers drop chunks whose time range passed the
policy's `drop_after`. Two consequences:

- **The policy clock is the partition column, not `expire_at`.** Archive chunks
  drop on `finished_at` age. A row's `expire_at` (archive time plus retention)
  is always later, so hypertable retention is stricter than vanilla expiry.
  Inside chunk lifetime, the expiry sweep still deletes rows whose `expire_at`
  passed; the aged end belongs to the policy. Setting
  `TASKQ_EVENT_RETENTION_PERIOD=0` registers no policy, which means keep
  everything.
- **The sweeps still run above the policy floor.** Each sweep reads the registered
  policy's `drop_after` horizon through `retention_policy_floor` and bounds its
  DELETE with it, so it does not re-delete rows the policy owns. The floor check
  fails open to "no floor" on vanilla or any probe error, which reverts the
  parent sweep to the unguarded range. The automatic orphan-attempt cleanup is
  stricter: it preserves probe ambiguity (including an unavailable
  `pg_extension` check) and skips its automatic orphan deletes with an
  unchanged cursor when the answer cannot be established, rather than scanning
  policy-owned chunks. That ambiguity no longer blocks the archive-expiry day
  latch.

A policy registered under TSL survives a later downgrade to Apache, and then
fails on every background run. Rows older than the dead policy's horizon are
deleted by nobody. `taskq doctor` reports this as storage-mode drift; restore
the license, re-run `taskq migrate up`, then disable properly if you meant to
downgrade.

## Measured trade-offs

The repository's benchmarks compare plain Postgres and hypertables on the
archive path:

- Plain Postgres with the archive page-keyset index is as fast or faster on the
  archive walk. A 10-million-row page walk measured 3.63 to 0.60 ms per page on
  plain tables, against 113 to 52 ms over hypertable chunks.
- The columnstore reduces archive storage by roughly 6 to 20 times depending on
  the data and reduces cold reads, which is what pays for the operational
  surface at scale.
- Apache's `count(*)` metadata advantage is columnstore-bound, so it does not
  apply without the TSL license.

Treat these as starting evidence, not a promise for your data. Measure your own
archive before enabling.

## Monitoring

| Question | Query |
|---|---|
| policy jobs and their next run | `timescaledb_information.jobs` (`policy_retention`, `policy_compression`) |
| compression settings | `timescaledb_information.compression_settings`, `compression_enabled` on `timescaledb_information.hypertables` |
| converted tables | `timescaledb_information.hypertables` |
| chunk inventory and size | `timescaledb_catalog.chunk`, or `show_chunks('"taskq".job_events')` |

A policy that stops running shows as chunk count growing without bound on the
aged end. Alert on chunk count per hypertable.

`taskq doctor` also reports the detected mode and any drift between the mode
and the registered policies.

## Turn it off

The conversion is forward-only, like the migrations. Setting
`TASKQ_TIMESCALEDB_HYPERTABLES=false` stops the deploy step from issuing new
hypertable SQL, but it does not convert the tables back or remove policies. A
converted schema keeps its chunk retention at the last registered intervals.

The explicit way back is:

```bash
taskq migrate disable-hypertables
```

Flip the flag off first. With the flag still true, the command exits `1` with
the remedy, because the library-level gate would otherwise be a silent no-op.

The disable path:

1. Counts archived job attempts whose job has no row in any archive parent
   table, live or left behind by a crashed earlier run, and refuses before it
   renames or swaps anything if it finds one (at most the recovery anchor's
   forward-only sequence move, which touches no row, can precede the
   refusal; see below).
2. Removes every registered policy, idempotently and refusing to swap tables
   under a live policy.
3. Copies rows into a restore table in one atomic `CREATE TABLE ... AS SELECT`,
   exercising the read path and decompressing compressed chunks before any name
   changes (for `job_events`, also reading `max(id)` from the restore table for
   sequence anchoring). The leftover-heap drop and this copy run as one
   transaction under the archive copy-window advisory lock, serialized against
   the maintenance orphan-cleanup slices' restore-heap discovery window (see
   the copy window below). The `{table}__hypertable_trash` copy is not staged
   here: it appears at step 4's rename, which does not take the copy-window
   advisory lock and is serialized against cleanup slices by the root table
   lock instead (see below). In
   autocommit mode, these bulk row copies run outside
   every `ACCESS EXCLUSIVE` lock; inside a caller-owned transaction, locks
   taken by earlier table swaps remain held until the outer transaction ends.
4. Runs the short metadata swap in one transaction (a savepoint inside a
   caller-owned transaction): parent-first `ACCESS EXCLUSIVE` pre-lock of the
   direct outbound foreign-key parents and the hypertable plus its inheritance
   descendants (without `ONLY`), the instant rename of the hypertable to
   `{table}__hypertable_trash` (its `ACCESS EXCLUSIVE` lock on the root also
   conflicts with a cleanup slice's root `ACCESS SHARE` lock, serializing the
   trash's appearance without the copy-window advisory lock), deterministic
   FK-first name cleanup, moving a
   vanilla table built by the bundled migrations into the freed name still
   empty, the metadata-only post-move statements (the enum retype on the
   empty moved-in `jobs_archive`), and the `job_events` sequence anchor past
   the source and restore-heap maxima and the source sequence's last allocated
   ID (including allocations whose rows were deleted before the copy). No row work of any
   size runs under the swap transaction's locks in autocommit mode. PostgreSQL
   deadlocks (`40P01`) on this swap are retried up to three attempts with
   backoff, logging `timescale-ddl-deadlock-retry` at warning level;
   non-deadlock errors propagate immediately.
5. Restores the rows from the trash, then absorbs both copies under one
   atomic twin-guarded insert and drop per copy (each locking only the copy in
   `ACCESS EXCLUSIVE` mode so no pre-rename writer can commit into it before
   the drop). Evaluating the anti-join inside that single insert avoids a
   double scan and lets authoritative concurrent deletes on the live table
   stand. An event row whose parent job a committed cascade delete already
   took is that delete's artifact and is dropped with the copy (retrying if an
   in-flight `DELETE FROM jobs` commits during the insert's FK check), while
   an archive row the expiry sweep took is preserved from the heap instead.
6. Restores the `job_events -> jobs` and `job_attempts_archive -> jobs_archive`
   foreign keys, skipping a key that is already validated without locking.
   The event key returns in PostgreSQL's two steps: `ADD CONSTRAINT ... NOT
   VALID` under the parent-first `SHARE ROW EXCLUSIVE` lock (metadata-only,
   milliseconds, with every write from that instant on constrained so a
   concurrent `DELETE FROM jobs` cascades again), then `VALIDATE CONSTRAINT`
   (in its own transaction in autocommit mode, checking existing rows without
   excluding event writers). Event rows a `DELETE FROM jobs` orphaned while no
   key could cascade them (inside this disable's own swap and row-return
   window) surface as a typed refusal carrying the one-statement cleanup
   instead of a raw constraint violation; in autocommit mode the `NOT VALID`
   constraint remains in place while you clean up and re-run to validate,
   whereas inside a caller-owned transaction rolling back the outer
   transaction rolls back a `NOT VALID` add performed in that transaction (a
   pre-existing `NOT VALID` constraint remains in place). For the archive key, a
   live-only census runs once more inside the transaction (or savepoint) that
   creates or validates it. Both foreign-key restorations retry only
   PostgreSQL deadlocks (`40P01`) up to three attempts with backoff.

No copy is dropped while any of its rescuable rows lacks a live twin (a
`job_events` row whose parent job is permanently gone is a committed
cascade's artifact, not a rescuable row), so a crash leaves every row in a
live table or a recoverable copy. Before rebuilding the staging
schema or starting a fresh swap, the next run finishes the crashed swap under
the same twin verification, re-anchoring a plain event table over
any surviving crash copies in one bounded, `ACCESS EXCLUSIVE` transaction
covering the live table and the trash across the ceiling read and the
setval. The ceiling is read from the trash's own retired id sequence's
`last_value` (metadata, never a scan of the index-stripped trash), running
before the archive census and the absorption, so no writer can
allocate an id a copy still holds while recovery is in flight. Crash
convergence, orphan absorption (after severing any legacy outbound foreign
keys first), and staging foreign-key drops use the same parent-first locking
and bounded `40P01` retry primitives.

Transaction ownership determines lock lifetime:

- **Autocommit mode** (used by `taskq migrate disable-hypertables`): each
  table's short metadata swap commits and releases its `ACCESS EXCLUSIVE`
  locks before row return and orphan absorption run, the final event sequence
  anchor runs in its own short `SHARE ROW EXCLUSIVE` transaction, and
  `VALIDATE CONSTRAINT` on `job_events` runs in its own transaction without
  excluding writers.
- **Caller-owned transaction** (`async with conn.transaction():`): the swap,
  row return, orphan absorption, foreign-key restores, and any crash-recovery
  anchor all execute inside the caller's transaction (using savepoints for
  bounded retries). Every lock acquired by those steps, including the
  `ACCESS EXCLUSIVE` locks on earlier swapped tables and direct outbound
  foreign-key parents (`jobs` when swapping `job_events`), remains held until
  the outer transaction commits or rolls back, and committing leaves all three
  tables plain with every restored row present and zero recovery debris. A
  caller-owned transaction must use `READ COMMITTED` isolation so the swap's
  `max(id)` capture and row-return absorption see concurrent commits;
  stable-snapshot transactions are refused before any write.

### Parentless archive attempts

A converted schema has no `job_attempts_archive` to `jobs_archive` foreign key,
because no table may reference a hypertable. The expiry sweep handles that
schema explicitly:

- **Parent-linked attempt deletion.** Whenever no validated foreign key is
  present (absent, or left `NOT VALID` by an earlier failed disable), an
  expiry batch first windows expired parents (bounded by the batch size), then
  deletes at most one batch of their `job_attempts_archive` rows, a
  row-bounded drain keyed by the windowed parent ids, seeking each parent's
  attempts down the table's own unique key, with **no** `started_at` floor
  filter, and finally deletes only the parents whose attempts are already
  gone. `batch_size` therefore bounds attempt rows as tightly as parent rows:
  a parent with a long retry history (the schema permits 32,767 attempts per
  job) cannot turn one bounded parent batch into an oversized attempt-row
  transaction. Because a parent leaves `jobs_archive` only after its attempts
  do, an aborted batch leaves the parent in place and a crash after commit
  removes both sides; no commit can leave a parentless attempt. Every
  committed batch's attempt deletes stay committed, so a statement-timeout
  abort costs one bounded batch instead of
  wedging the same oversized one forever. This covers Apache, policy-less,
  and TSL deployments, including a cross-floor attempt
  (`attempt.started_at < floor <= parent.finished_at`) whose parent expires
  above the policy floor: the attempt leaves with its parent instead of
  becoming an orphan.
- **Bounded automatic orphan-backlog cleanup.** After parent expiry on a
  schema without a validated foreign key, the sweep keyset-scans
  `job_attempts_archive` along its existing
  unique key (`(job_id, attempt)` on plain tables, `(job_id, attempt,
  started_at)` on hypertables), probes `jobs_archive` per bounded slice, and
  deletes pre-existing parentless attempts under the batch timeout, breaker,
  drain gate, and a per-run attempt cap. Each slice fetches at most
  `batch_size + 1` rows, processes only the first `batch_size`, and uses the
  extra row to prove more keys exist, so an exact boundary reaches end of range
  without an extra empty slice. The cursor advances only past committed slice
  rows and resets on pass completion, validated-FK-present shape, key-shape change, and
  policy floor activation, removal, or widening; an active floor horizon that
  moves forward keeps the cursor. The DELETE re-checks parent absence itself,
  and that re-check spans every extant crash-recovery copy of `jobs_archive`
  (`jobs_archive__hypertable_trash`, `jobs_archive__restore`) - the same
  population the disable's census spans - so an attempt whose parent survives
  only in a copy is spared until convergence absorbs the parent. A parent
  re-archived from the live table is serialized, not merely re-checked: each
  cleanup slice holds a second per-schema advisory lock, the archive writer
  window, exclusively from before its first read through commit, and each
  ordinary prune archive writer batch takes that lock shared as the first
  statement of its bounded batch transaction. A normal prune re-archive
  therefore either commits before the slice's window opens, so the guarded
  DELETE sees the parent and spares the attempt, or waits for the slice to
  commit; it can never commit between the slice's probe and its DELETE. The
  contract is cooperative: direct-SQL writers and archive writers from older
  versions do not take the writer-window advisory lock (the same boundary the
  recovery-copy staging window carries), and against them the DELETE's own
  snapshot check still spares a parent already committed when the statement
  runs but cannot see one committing during it. The copy population is
  likewise stable under concurrency, not a point-in-time guess, through two
  mechanisms. Each slice and the disable's restore-heap staging share one
  per-schema advisory copy-window lock, so a `jobs_archive__restore` heap
  cannot be staged between a slice's parent-population discovery and its
  guarded DELETE - staging waits for the in-flight slice, and slices after
  it see the heap through their own discovery. The `jobs_archive__hypertable_trash`
  appears through the metadata swap's `ALTER TABLE ... RENAME`, which does
  not take that advisory lock; the slice's root `ACCESS SHARE` table lock
  on `jobs_archive`, held from before the shape read through commit,
  conflicts with the rename's `ACCESS EXCLUSIVE` lock, so the rename either
  commits before the slice takes its table lock (the shape read sees the
  trash) or waits for the slice to commit. The copy window does not block
  archive writers: staging takes only the copy-window lock, and every
  cleanup slice takes the copy-window lock first and the writer-window lock
  second, both before any table lock.
  A copy that crash convergence or the disable's row return
  absorbs away mid-window instead is not serialized by either mechanism: it
  drops the relation after the shape read, so the slice's guarded DELETE
  fails loudly on the rendered reference, the undefined-table error
  propagates through the batch failure arms and breaker accounting, and the
  next pass performs a fresh shape read (there is no same-batch retry); no
  slice ever deletes against a stale population. A slice that contends with
  an active disable, or with an archive writer batch, waits at most its
  statement timeout, then the batch fails loudly and the pass retries; it is
  never reported as a successful empty scan. The copies are unindexed, so
  every orphan-bearing slice that reaches the guarded DELETE scans each
  extant copy; a healthy slice with no orphan candidates never reaches that
  DELETE and stays probe-cheap, while a copy-parented attempt falls through
  to the exact guard, which spares it. An
  armed TSL retention policy bounds this automatic scan to `started_at >= floor`
  so aged chunks stay the chunk policy's work; a clean no-policy answer runs
  full-range; an ambiguous policy probe skips the automatic orphan phase with
  zero orphan deletes and an unchanged cursor. The leader archive-expiry loop
  owns one in-process cursor for its process lifetime, so a capped automatic
  pass resumes from the last committed key on the next run and advances across
  days while the parent-expiry day latch stays independent: only the
  expired-parent cap or a drain-gate stop (including during the orphan phase)
  leaves the day incomplete. A new leader process or loop starts from the
  initial cursor; durable cross-failover cursor state would need a migration,
  so the reset is best effort. Automatic cap, ambiguity, incomplete, and
  cleanup summaries are logged under the orphan event names. The standalone
  `taskq.worker.leader.cleanup_orphan_archive_attempts(conn, schema=...)` helper
  targets the same keyset cleanup full-range, ignoring any policy floor and
  draining resumed bounded slices until the archive is scanned or `drain_gate`
  stops, summing deletes across slices; each call starts from the beginning
  because it persists no cursor across invocations. Logs report completion or
  incomplete state, and the helper returns the total count it deleted. When
  the orphan phase runs on an autocommit connection, each bounded slice
  forces READ COMMITTED on its own transaction instead of inheriting a
  session, database, or role default isolation, so a parent committed while
  the slice waits on an advisory window stays visible. Inside a caller-owned
  transaction the caller owns isolation and both entry points require READ
  COMMITTED: a stable snapshot can hide a parent restored by convergence, so
  the phase refuses it before deletion rather than risking a false orphan
  delete.
- **Inter-policy transient in TSL mode (self-healing).** Under `timescale-tsl`,
  `jobs_archive` (partitioned on `finished_at`) and `job_attempts_archive`
  (partitioned on `started_at`) derive the same chunk interval and retention
  horizon from `TASKQ_ARCHIVE_RETENTION_PERIOD`. An attempt's `started_at` and
  its parent's `finished_at` sit within the job's own lifetime (a
  deadline-exceeded or abandoned synthetic attempt is even stamped moments
  after its parent finished), so the two tables' matching chunks age past the
  same horizon within that bounded skew, in either order. The two retention
  policies run on independent background schedules, however, so
  `jobs_archive`'s policy can drop an aged chunk before
  `job_attempts_archive`'s next run drops its matching chunk. Waiting for both
  policies to run clears that transient without manual deletes.
- **Pre-existing or direct-SQL orphan backlog.** Rows written while the foreign
  key was absent by an older release or direct SQL can still be parentless.
  The automatic cleanup removes the ones the active policy does not own; the
  standalone helper removes the rest full-range. Until they are gone,
  `disable-hypertables` refuses as described below.

With an armed TSL retention policy, `archive_expiry_sweep` restricts its
parent-row work to rows at or above the policy's `now - drop_after` floor, while
new archive rows receive `expire_at = clock_timestamp() +
archive_retention_period`. If row `expire_at` stamps fall earlier than the
registered policy's horizon (for example after lowering
`TASKQ_ARCHIVE_RETENTION_PERIOD` on workers before re-running `taskq migrate up`
to update the policy, or writing earlier custom stamps), the sweep deletes those
parents *and* their attempts together above the floor. Below the floor, parents
stay policy-owned, and so do attempts whose parents were not row-deleted, with
the cross-floor exception above preserved: an attempt started below the floor
whose parent expires above it leaves with that parent rather than waiting for
the chunk policy.

Restoring the foreign key over such rows would fail after the tables had
already been swapped back to plain, which leaves a vanilla schema with no
foreign key and makes every re-run fail at the same statement. The disable
refuses first instead, before it removes a policy or moves a table name, so a
refused run leaves the converted schema exactly as it was:

```text
taskq migrate disable-hypertables refuses to run: the archive holds 1 archived
job attempt key(s) whose job has no row in any archive parent table, and the
vanilla job_attempts_archive -> jobs_archive foreign key cannot be validated
while they exist.
```

The count is of distinct `(job_id, attempt)` keys, so one attempt present in
two crash copies counts once. The message names every relation that holds a
parentless key and prints a cleanup statement for each of them.

If the earlier run crashed, `job_attempts_archive__hypertable_trash`,
`job_attempts_archive__restore`, `jobs_archive__hypertable_trash`, or
`jobs_archive__restore` can be present. Those copies are part of the
population: the next run absorbs them into the live tables, so an attempt that
survives only in a copy is still an attempt the foreign key has to accept, and
a parent that survives only in a copy still counts as its parent. The refusal
never tells you to delete from the live table alone when copies are present.
The printed statements delete from every relation that holds a parentless key,
against the union of every parent relation that exists at that moment.

Export the rows you want to keep first, then run every printed statement and
re-run the command. When the refusal names only the live
`job_attempts_archive`, `cleanup_orphan_archive_attempts` is a bounded,
full-range alternative to its printed DELETE. The helper does not clean
crash-recovery copies, so every printed statement remains required when those
copies are present. While any copy is present, the helper and the automatic
orphan phase judge parent existence against that same union of extant parent
relations, so they delete no attempt whose parent a copy still holds; the
copy-side rows themselves stay the printed statements' work. That union is
race-proof for appearing copies through two mechanisms: a restore heap cannot
be staged inside a cleanup slice's discovery-to-delete window because the
disable's staging and every cleanup slice share one per-schema advisory
copy-window lock (staging waits for the in-flight slice, and slices after the
staging discover the heap themselves), while the `jobs_archive__hypertable_trash`
appears through the metadata swap's rename, whose `ACCESS EXCLUSIVE` lock
conflicts with the slice's root `ACCESS SHARE` table lock. A copy absorbed
away mid-window is not covered by either mechanism: the slice's guarded
DELETE fails loudly on the rendered reference, the error surfaces through
the batch failure arms and breaker accounting, and the next pass re-reads
the shape fresh rather than retrying in the same batch. Parent visibility
against ordinary re-archive is serialized
separately: prune archive writer batches take a per-schema archive
writer-window lock shared as the first statement of each batch transaction,
and every cleanup slice holds it exclusively across its discovery-to-delete
window, so a normal writer batch commits before the slice's window or waits
for the slice to commit; direct-SQL and older-version writers do not take
that cooperative lock. The refusal
never deletes anything itself. With no crash
copies, the cleanup looks like this:

```sql
DELETE FROM "taskq".job_attempts_archive t
WHERE NOT EXISTS (SELECT 1 FROM "taskq".jobs_archive p WHERE p.id = t.job_id);
```

### Why a maintenance window matters here

The preflight census is a point-in-time read, and the swap copies rows over
several statements. Run the disable while no worker can archive, and the
sweep cannot delete a parent between the census and the restore, so an
orphan-free archive stays orphan-free and the refusal is guaranteed to happen
before any change or not at all.

Each archive census scans the full archive population (`jobs_archive` and
`job_attempts_archive`, plus any crash-recovery copies during preflight): a
normal converted disable runs the preflight census before mutation and a
live-only census under the final lock (plus a post-convergence census if crash
copies were absorbed). Each census logs a
`hypertable-disable-archive-census-started` info event with the stage and
scanned relation names so long scans stay visible in operator logs.

With an active archive writer outside a window, a parent can be deleted after
the preflight passed. The disable then stops at the next live census, which is
the post-convergence one when it absorbed crash debris and otherwise the final
one under the archive lock, and refuses with the same typed error and the same
remediation. That is a late refusal, not a corrupt state: remove the rows,
then re-run the command, and it converges. The final lock is
`SHARE ROW EXCLUSIVE` on both archive tables, the level `ADD FOREIGN KEY`
takes for itself, so a writer either commits before the lock is granted (the
census sees its row) or waits across the full live census and the foreign-key
validation scan (`ADD CONSTRAINT` or `VALIDATE CONSTRAINT`) until the
constraint exists. Because migration DDL widens session timeouts to unlimited,
that writer wait on a large archive can exceed bounded archive writers'
per-batch statement budgets (for example, bounded archive sweeps default to a
4-second `statement_timeout`), causing sweep batches to time out and degrade
their batch sizer or circuit breaker if run outside a maintenance window.

A refusal that happens after the policy step leaves the registered policies
removed. If the archive tables are still hypertables at that point, they stay
without a chunk-drop policy until the command is re-run, so old chunks keep
their rows and nothing is lost; the row-level sweeps continue to run.

Two more details to know:

- **The copy window.** Workers keep running; the migration lock serializes
  migrators only. Two narrow cooperative windows apply. The staging
  transaction and every maintenance orphan-cleanup slice share the
  per-schema archive copy-window advisory lock, which protects the restore
  heap's appearance: staging can wait behind cleanup slices already holding
  or queued for the lock, and a cleanup slice that reaches the copy window
  while a disable is staging waits at most its statement budget, fails
  loudly through its batch breaker, and retries on its next pass - it is
  never reported as a successful empty scan. The `jobs_archive__hypertable_trash`
  is produced by the metadata swap's rename, which does not take the
  copy-window lock; the slice's root `ACCESS SHARE` table lock on
  `jobs_archive` conflicts with the rename's `ACCESS EXCLUSIVE` lock, so the
  trash appears either before the slice's shape read or after its commit.
  Staging takes only the copy window and does not block ordinary archive
  writers. A copy absorbed away by crash convergence or the disable's row
  return mid-slice is not serialized by either window: the guarded DELETE
  fails loudly on the rendered reference and the next pass re-reads the
  shape fresh. While recovery copies are unindexed, any orphan-bearing slice
  that reaches the guarded DELETE scans each extant copy; a healthy slice
  skips that scan. The archive writer window is separate: ordinary prune
  archive writer batches take it shared as the first statement of their
  batch transaction, while each cleanup slice holds it exclusively from
  before its first read through commit, so a normal re-archive either commits
  before a slice's window or waits for the slice to commit; direct-SQL and
  older-version writers do not take this cooperative lock. A cleanup slice
  acquires the copy window first and the writer window second, both before
  any table lock. Each cleanup slice forces READ COMMITTED on its own
  transaction when it owns it; a stable-snapshot caller transaction is
  refused. A row committed between the restore-table copy and the rename
  lands in the trash and comes back. The swap refuses loudly if a hypertable's
  widened uniqueness admits rows the vanilla primary key cannot hold.
- **The event id sequence.** The restored sequence is anchored forward past
  the restored maximum and the source sequence's last allocated ID, so IDs
  whose rows retention deleted before the copy cannot be reissued (with one
  narrow legacy boundary: an old empty-table anchor persisted at
  `(last_value=1, is_called=false)` after ID 1 was deleted is
  indistinguishable from a genuinely fresh sequence and can reissue ID 1). In
  autocommit mode, the final anchor's maximum read and its `setval` share one
  short `SHARE ROW EXCLUSIVE` transaction on `job_events`, and an
  already-called sequence keeps its called flag even when the restored table
  is empty; inside a caller-owned transaction, any swap or recovery anchor runs
  under the transaction's retained locks, and the final step re-anchors
  forward-only without taking an additional `SHARE ROW EXCLUSIVE` lock (leaving
  already-plain empty sequences untouched). A writer committing around that
  boundary cannot be handed another writer's ID.

## Related documentation

- [Configuration](configuration.md): retention settings and the flag.
- [Scaling](scaling.md): storage planning.
- [Maintenance sweeps](maintenance-sweeps.md): the row-level sweeps.
- [Deployment](deployment.md): running migrations.
