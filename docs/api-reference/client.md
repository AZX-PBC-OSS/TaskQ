# Client

`TaskQ`, `JobsClient`, `TaskQClient`, `JobHandle`, `CancelResult`, `ActorsClient`,
and `parent_tags`.

`TaskQClient` is the structural `typing.Protocol` satisfied by both `TaskQ` and
`JobsClient`; annotate injected clients with it so application services take a
production facade and an in-memory test client alike. See the [Clients guide's
injection section](../guides/jobs-clients.md#the-taskqclient-injection-type).

`TaskQ.watch_events()` streams the fleet's job lifecycle events; its read
model, exports and error contract are on the [Lifecycle Events API
reference](events.md), and the [Lifecycle Events guide](../guides/lifecycle-events.md)
walks the cursor modes, delivery guarantees and a webhook delivery recipe.

::: taskq.client._protocol

::: taskq.client._taskq

::: taskq.client._jobs

::: taskq.client._handle

::: taskq.client._actors.ActorsClient

## `parent_tags()`

The parent-context context manager the worker entry installs. Re-exported on
`taskq.client` and on the `taskq` package — import it as `from taskq.client import
parent_tags`. The internal `set_parent_tags` setter stays private; the context
manager is the supported way to scope parent propagation. Usage is in the [Clients
guide's tag inheritance
section](../guides/jobs-clients.md#setting-the-parent-context-parent_tags).

::: taskq.client._enqueuer.parent_tags
