# Microsoft Entra ID (Azure)

`EntraIdProvider`, `EntraIdPgProvider`, `EntraIdRedisProvider`, and the raw
token fetchers acquire Microsoft Entra ID tokens for Postgres and Redis. They
ship in the optional `taskq-py[aad]` extra, which includes `aiohttp`, and use
`azure.identity` and `azure.identity.aio`.

The [Managed identities guide](../guides/managed-identities.md) covers the
role assignment, the Postgres role precedence rules, and a full worker example.

::: taskq.aad
