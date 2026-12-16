# Worker

Worker process internals: the entry point, dispatcher, consumer, heartbeat,
leader election, shutdown, and the workgroup supervisor.

`taskq.worker` is a lazy `__getattr__` module that re-exports selected names
from its submodules on first access, so it renders no useful members on its
own. The directives below target the concrete submodules. The
[Workers guide](../guides/workers.md) is the task-oriented walkthrough.

## Process entry point, registration, producer and consumer loops

::: taskq.worker.run

## Maintenance leader (election, sweeps, cron, prune and archive)

::: taskq.worker.leader

## Dispatch

::: taskq.worker.dispatch

## Heartbeat and cancellation

::: taskq.worker.heartbeat

::: taskq.worker.cancel

## Shutdown

::: taskq.worker.shutdown

## Drain (until-idle monitor and exit codes)

::: taskq.worker.drain

## Workgroup supervisor

::: taskq.worker.workgroup
