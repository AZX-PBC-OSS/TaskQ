# Retry

`taskq.retry` is the retry engine: the `RetryPolicy` model actors declare, the
classifier hooks that decide per-failure outcomes, the backoff computations,
and the lifecycle hooks.

The [Retries guide](../guides/retries.md) explains the behavior. This page is
the module index.

```python
from taskq.retry import RetryClassifier, RetryPolicy
```

## Names the guides describe without naming

Eight public names in this module are easy to miss because the guides describe
their effects instead of the symbol. All eight render under the module
directive below.

| Name | Role |
|---|---|
| `compute_backoff` | The delay computation every retry path shares: curve (exponential, linear, fixed), then the effective cap (`min(policy.cap, max_retry_backoff)`), then a jitter draw from a band fitted under the cap. It is not Full Jitter, which collapses toward zero on the first attempt. |
| `invoke_on_success` / `invoke_on_cancel` / `invoke_on_retry_exhausted` | The three `@actor` lifecycle-hook invokers. Each runs a sync or async hook under a timeout. A hook failure is logged and never changes the outcome that was already decided. |
| `safe_mark_failed_or_retry` | Wraps the backend's `mark_failed_or_retry` and catches `WorkerOwnershipMismatch`: it returns the persisted `JobRow` on success and `None` on a mismatch or a fenced-out epoch, which tells the caller to skip the `on_retry_exhausted` hook. |
| `time_budget_as_interval` | Renders an indefinite policy's `time_budget` as the Postgres `interval` the enqueue path passes, so `schedule_to_close = clock_timestamp() + time_budget` is computed at insert time. |
| `MAX_ATTEMPTS_SMALLINT_CEILING` | `32767`, the ceiling of the `jobs.max_attempts` `smallint` column. |
| `MAX_ENQUEUABLE_MAX_ATTEMPTS` | `32766`, one below the ceiling and the largest `max_attempts` a fresh enqueue or policy may carry. The spare unit is the headroom a reclaim needs when it adds one. |

## Module reference

::: taskq.retry
