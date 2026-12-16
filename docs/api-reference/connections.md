# Connections (bring your own)

Connection hook points for embedders: `WorkerConnections` per-role overrides
and the `PoolFactory`, `ConnFactory`, and `RedisFactory` type aliases.

The [Managed identities and BYO connections
guide](../guides/managed-identities.md) covers the ownership rules: TaskQ
never closes a resource you pass in.

::: taskq.connections
