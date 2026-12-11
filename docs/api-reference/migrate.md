# Migrations

Forward-only SQL migration runner.

For a read-only readiness check from application code, without writing to the database or acquiring
the migration advisory lock, `taskq.migrate.schema_status(conn, schema=...)` returns a frozen
`SchemaStatus` snapshot; `taskq.migrate.evaluate_schema_status(applied, schema=...)` evaluates ledger
rows you already hold on another driver's connection. See
[Deployment: programmatic readiness checks](../guides/deployment.md#programmatic-readiness-checks-schema_status)
for the predicates that suit each deployment policy.

::: taskq.migrate
