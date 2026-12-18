# Actors

The `@actor` decorator, `ActorRef`, and the supporting types.

The [Actors guide](../guides/actors.md) covers registration, payload models,
retry policies, actor tags, control-flow signals, and deregistration. This page
is the module index.

`@actor(tags=...)` declares default job tags stored as an immutable
`ActorRef.tags` tuple, and `ActorRef.with_options(tags=...)` keeps, clears, or
replaces them. The reference below documents the exact signatures and the
validation the declaration applies.

::: taskq.actor
