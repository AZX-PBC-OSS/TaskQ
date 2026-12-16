# Examples

Working examples for the three ways people use TaskQ: evaluating it, building with it, and operating it. Each page states what it needs and gives you something you can run.

## Evaluating TaskQ

Start here if you are deciding whether TaskQ fits your stack.

| Page | What you get |
|---|---|
| [How TaskQ compares](../getting-started/comparing-taskq.md) | A practical comparison with other Python job libraries and queue systems. |
| [Quick start](../getting-started/quick-start.md) | Install, migrate, enqueue one job, and watch a worker run it. |

## Building with TaskQ

Start here once you have a database and a worker running.

| Page | What you get |
|---|---|
| [Developer recipes](developer-recipes.md) | Typed actors, batches, FastAPI streaming, rate limits, workflows, cron, and fast tests. |
| [Usage patterns](usage-patterns.md) | Picking the unit of work, transactional enqueues, deduplication, tenant isolation, rate-limited APIs, and long-running jobs. |
| [Testing patterns](testing-patterns.md) | Choosing a test tier, template-database tests, workflow tests, Admin UI tests, and DI overrides. |
| [Document ingestion pipeline](doc-ingest.md) | A complete fan-out pipeline that extracts, enriches, and indexes documents. |
| [Tutorial](../guides/tutorial.md) | The same core features assembled into a runnable application. |
| [LedgerWatch adoption story](../guides/ledgerwatch-adoption.md) | A compliance service built on TaskQ workflows, with the full example and the lessons from the build. |

## Operating and managing TaskQ

Start here when TaskQ is already deployed and you need to keep it healthy.

| Page | What you get |
|---|---|
| [Operations and administration recipes](operator-recipes.md) | Routine commands and SQL for queues, workers, retries, and maintenance. |
| [Admin UI](../guides/admin-ui.md) | The built-in console for jobs, queues, workers, schedules, and dead letters. |
| [Alert runbooks](../guides/runbooks.md) | What to do when a shipped alert fires, with confirmation queries and recovery steps. |

## Reading the code samples

Most examples are complete files. A bare `python` fence runs on its own with the prerequisites named above it. Fences tagged `python no-exec - reason` are excerpts or need a live service, such as PostgreSQL, Redis, FastAPI, or a worker process.

For local setup, see [Installation](../getting-started/installation.md).
