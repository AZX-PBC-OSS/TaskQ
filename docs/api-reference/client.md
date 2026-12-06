# Client

`TaskQ`, `JobsClient`, `JobHandle`, `CancelResult`, and `ActorsClient`.

`TaskQ.watch_events()` streams the fleet's job lifecycle events; its read
model, exports and error contract are on the [Lifecycle Events API
reference](events.md), and the [Lifecycle Events guide](../guides/lifecycle-events.md)
walks the cursor modes, delivery guarantees and a webhook delivery recipe.

::: taskq.client._taskq

::: taskq.client._jobs

::: taskq.client._handle

::: taskq.client._actors.ActorsClient
