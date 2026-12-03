# Credential Providers

Vendor-neutral credential provider Protocols (`PgCredentialProvider`,
`RedisCredentialProvider`), the `PgCredential` / `RedisCredential` carriers,
the `make_*` factory builders, the `ReloadSchedule` a factory-built pool is
rebuilt on, and `enrich_pg_dsn`. Provider-specific
implementations live in the [`taskq-py[aad]`](aad.md), [`taskq-py[aws]`](aws.md),
and [`taskq-py[vault]`](vault.md) extras. See the
[Managed Identities guide](../guides/managed-identities.md) for usage.

::: taskq.auth
