# Client

`TaskQ`, `JobsClient`, `TaskQClient`, `JobHandle`, `NotFinished`, `CancelResult`,
`ActorsClient`, and `parent_tags`.

`NotFinished` is `JobHandle.poll_result()`'s frozen outcome for a non-terminal job;
it carries the status the single read observed. See the [Clients guide's
`poll_result()` section](../guides/jobs-clients.md#poll_result).

`TaskQClient` is the structural `typing.Protocol` satisfied by both `TaskQ` and
`JobsClient`; annotate injected clients with it so application services take a
production facade and an in-memory test client alike. See the [Clients guide's
injection section](../guides/jobs-clients.md#the-taskqclient-injection-type).

`TaskQ.watch_events()` streams the fleet's job lifecycle events; its read
model, exports and error contract are on the [Lifecycle Events API
reference](events.md), and the [Lifecycle Events guide](../guides/lifecycle-events.md)
walks the cursor modes, delivery guarantees and a webhook delivery recipe.

`parent_tags` is the parent-context context manager the worker entry installs,
re-exported on `taskq.client` and `taskq` (`from taskq.client import parent_tags`).
The internal `set_parent_tags` setter stays private; see the [Clients guide's tag
inheritance section](../guides/jobs-clients.md#setting-the-parent-context-parent_tags)
for usage.

::: taskq.client._protocol

::: taskq.client._taskq

::: taskq.client._jobs

::: taskq.client._handle

::: taskq.client._actors.ActorsClient

::: taskq.client.parent_tags
