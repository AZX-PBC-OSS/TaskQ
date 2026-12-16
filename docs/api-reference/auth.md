# Credential Providers

Vendor-neutral credential provider protocols (`PgCredentialProvider`,
`RedisCredentialProvider`), their result types (`PgCredential`,
`RedisCredential`), the `make_*` factory builders, the `ReloadSchedule` a
factory-built pool is rebuilt on, and `enrich_pg_dsn`.

Vendor implementations live in the [`taskq-py[aad]`](aad.md),
[`taskq-py[aws]`](aws.md), and [`taskq-py[vault]`](vault.md) extras. The
[Managed identities guide](../guides/managed-identities.md) covers wiring a
provider into a worker.

::: taskq.auth
