# Migrations

The forward-only SQL migration runner: discovery, the schema ledger, checksum
verification, phased apply, and the failure diagnoses.

For a read-only readiness check from application code, use
`taskq.migrate.schema_status(conn, schema=...)`. It returns a frozen
`SchemaStatus` snapshot without writing to the database or taking the
migration advisory lock. `taskq.migrate.evaluate_schema_status(applied,
schema=...)` evaluates ledger rows you already hold on another driver's
connection.

The [Deployment guide](../guides/deployment.md)
shows the predicates that suit each deployment policy. The
[upgrading notes](../guides/upgrading/migrations.md) cover rollout order and
recovery.

::: taskq.migrate
