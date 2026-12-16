# Client

`TaskQ`, `JobsClient`, `TaskQClient`, `JobHandle`, `NotFinished`,
`CancelResult`, `ActorsClient`, `parent_tags`, and
`worst_case_client_close_timeout`.

`NotFinished` is the frozen outcome `JobHandle.poll_result()` returns for a
non-terminal job. It carries the status the single read observed. See the
[Clients guide's `poll_result()` section](../guides/jobs-clients.md).

`TaskQClient` is the structural `typing.Protocol` that both `TaskQ` and
`JobsClient` satisfy. Annotate injected clients with it so a service can take
a production facade or an in-memory test client. See the [Clients guide's
injection section](../guides/jobs-clients.md).

`ActorsClient.get()`, `set_capacity()`, and `deregister()` accept either a
registered actor name or an `ActorRef` symbol, and both address the same stored
`actor_config` row.

`TaskQ.watch_events()` streams the fleet's job lifecycle events. The [Lifecycle
events API reference](events.md) documents the read model, exports, and error
contract; the [guide](../guides/lifecycle-events.md) covers cursor modes,
delivery guarantees, and a webhook recipe.

`parent_tags` is the parent-context manager the worker entry installs,
re-exported on `taskq.client` and `taskq` (`from taskq.client import
parent_tags`). The internal setter stays private. See the [Clients guide's tag
inheritance section](../guides/jobs-clients.md).

`worst_case_client_close_timeout` computes the modelled worst-case tail of
`TaskQ.close()` before a client instance exists (`from taskq.client import
worst_case_client_close_timeout`). See the [Clients guide's close-sizing
section](../guides/jobs-clients.md).

::: taskq.client._protocol

::: taskq.client._taskq

::: taskq.client._jobs

::: taskq.client._handle

::: taskq.client._actors.ActorsClient

::: taskq.client.parent_tags

::: taskq.client.worst_case_client_close_timeout
