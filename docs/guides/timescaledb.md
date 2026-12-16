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

- `timescale-apache` and `vanilla` differ only in the hypertables. Retention
  behavior, guarantees, and the prune watermark are identical.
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
created with.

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
  DELETE with it, so it does not re-delete rows the policy owns. The check
  fails open to "no floor" on vanilla or any error, which reverts to the
  unguarded sweep.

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

1. Removes every registered policy, idempotently and refusing to swap tables
   under a live policy.
2. Copies rows into a restore table and verifies the count, exercising the read
   path and decompressing compressed chunks before any name changes.
3. Renames the hypertable to `{table}__hypertable_trash`, which is instant and
   leaves rows in both places.
4. Moves a vanilla table built by the bundled migrations into the freed name,
   so primary keys, indexes, foreign keys, column order, and defaults match a
   schema that never converted.
5. Restores the rows from the trash and verifies both copies before dropping
   the trash.

A crash at any stage leaves every row in at least two places. The next run's
first act finishes the swap under the same count and twin verification.

Two windows to know:

- **The copy window.** Workers keep running; the migration lock serializes
  migrators only. A row committed between the count check and the rename lands
  in the trash and comes back. Run the disable in a maintenance window when no
  worker archives. The swap refuses loudly if a hypertable's widened uniqueness
  admits rows the vanilla primary key cannot hold.
- **The event id sequence.** The restored sequence is anchored forward to the
  greater of its own position and the restored maximum id. On an empty restored
  table, the next event id can reuse one id the prune watermark already claims
  gone. A caught-up `watch_reclaims` consumer will not see that one event; a
  lagging consumer fails visibly. This is one id, once, at the boundary.

## Related documentation

- [Configuration](configuration.md): retention settings and the flag.
- [Scaling](scaling.md): storage planning.
- [Maintenance sweeps](maintenance-sweeps.md): the row-level sweeps.
- [Deployment](deployment.md): running migrations.
