# Operational Insights

`taskq.insights` is the read-only SQL layer over the job ledger. Every
`fetch_*` function takes a caller-owned connection and schema name, runs one
bounded aggregate, and returns plain rows or carrier objects. The module
imports without FastAPI, Redis, or a running worker, and `asyncpg` is typed
only under `TYPE_CHECKING`.

The [Operational insights guide](../guides/insights.md) explains the
definitions behind each metric, the archive retention floor, and how the
numbers map to a decision. The [Admin UI
guide](../guides/admin-ui.md#insights) shows the rendered insights page, and
the [CLI guide](../guides/cli.md#insights) covers `taskq insights`.

::: taskq.insights
    options:
      members:
        - INSIGHTS_CONTRACT_VERSION
        - INSIGHTS_TREND_BUCKETS
        - INSIGHTS_WINDOWS
        - QUEUE_PARTITIONS_DEFAULT_LIMIT
        - QUEUE_PARTITIONS_LIMIT_CEILING
        - QUEUE_STATUS_COUNTS_LIMIT_CEILING
        - QueuePartitionOccupancy
        - QueuePartitionPage
        - StrandedActorJobs
        - fetch_actor_backlog
        - fetch_cron_ledger
        - fetch_drain_estimates
        - fetch_failure_summary
        - fetch_failure_trend
        - fetch_open_dead_letter_summary
        - fetch_overprovisioning
        - fetch_queue_imbalance
        - fetch_queue_partitions
        - fetch_queue_status_counts
        - fetch_stranded_jobs
        - fetch_wait_distribution
        - fetch_worker_busy_ratio
