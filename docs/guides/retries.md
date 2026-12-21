# Retry System

When an actor raises, TaskQ evaluates its `RetryPolicy` to decide whether to
reschedule the job or mark it failed. This guide covers retry kinds, backoff curves,
classification hooks, deadlines, and the control-flow signals that bypass the policy.
Reach for it when an actor needs a different retry budget, when failures need
classification by status rather than by exception type, or when you need to reason
about how many attempts a crash costs.

## Overview

The retry decision runs on genuine exceptions. Two control-flow signals, `Snooze` and
`RetryAfter`, are handled separately and follow different attempt accounting (see
[Control-flow signals](#control-flow-signals)).

Exceptions that do not derive from `Exception` are handled too: a `BaseException`
subclass raised by an actor body (a custom panic-grade type, or `SystemExit` from a
sync actor calling `sys.exit()` in its executor thread) is captured at the attempt
boundary and classified like any failure. The row lands `failed` with the exception's
own type name as `error_class`, and the worker survives to run its remaining jobs.
The one deliberate exception is `KeyboardInterrupt`: it is operator intent, never an
actor outcome, and it propagates (the row is recovered by lease reclaim).

The same rule holds wherever user code runs inside a worker frame TaskQ owns, each
recording its own outcome instead of killing the worker: a cron payload factory's
`sys.exit()` becomes that schedule's tick failure, a notify connection factory's is
an ordinary reconnect failure, a classifier or lifecycle hook's is a logged hook
failure, and a DI provider factory's is an attempt-level failure. Each converted path
raises a typed wrapper whose `.original` is the user exception, and the recorder
unwraps it, so the wrapper's name never reaches a row, log, or span.

One family sits outside this: the credential-reload machinery runs its factories
under `asyncio.wait_for` with `except Exception` only, so a factory's `sys.exit()`
there ends the worker with exit 1. At the slot-pool open that is the documented
contract (a worker that cannot open its transaction connections fails to boot); in
the reload loops a credential factory must not call `sys.exit()`.

---

## RetryPolicy: field reference

`RetryPolicy` is a frozen Pydantic model imported from `taskq.retry`. The module's
full surface is indexed in the [Retry API reference](../api-reference/retry.md).

| Field | Type | Default | Semantics |
|---|---|---|---|
| `kind` | `"transient" \| "indefinite" \| "non_retryable"` | `"transient"` | Retry strategy; see [Retry kinds](#retry-kinds). |
| `max_attempts` | `int` | `3` | Maximum total attempts for `"transient"`. Must be `>= 1` and `<= 32767` (the `smallint` column ceiling); a fresh enqueue may carry at most 32766. Ignored by `"indefinite"`. |
| `time_budget` | `timedelta \| None` | `None` | Only active when `kind="indefinite"`. The enqueue path computes `schedule_to_close = now + time_budget`. A warning fires at decoration time when set on another kind. |
| `backoff` | `"exponential" \| "linear" \| "fixed"` | `"exponential"` | Backoff algorithm; see [Backoff algorithms](#backoff-algorithms). |
| `base` | `timedelta` | `timedelta(seconds=5)` | Starting delay. Must be `> 0`. |
| `cap` | `timedelta` | `timedelta(hours=1)` | Per-actor ceiling on the computed delay before jitter. Must be `>= base`. |
| `jitter` | `float` | `0.2` | Multiplicative jitter on the computed curve. Must be in `[0.0, 1.0]`. Explicit `RetryOverride.delay` values are honored exactly. |

Validation happens at construction: `max_attempts >= 1`, `base > 0`, `cap >= base`,
and `jitter` in `[0.0, 1.0]` all raise `ValidationError` when violated. A zero or
negative `base` would degenerate the curve into a zero-period retry loop that
monopolises a worker slot; rows stamped by earlier releases that accepted that
structure are floored at the retry and reclaim writes instead.

---

## Retry kinds

### `"transient"` (default)

Retries up to `max_attempts` total attempts: it retries while `attempt <
max_attempts` and fails permanently at `attempt >= max_attempts`. `max_attempts=1`
makes the first failure terminal. If a retry is due but the next dispatch would land
past `schedule_to_close`, the job fails with `error_class="DeadlineExceeded"`
instead: the deadline is enforced in SQL at the retry write.

```python no-exec - fragment, names bound by an earlier fence
from taskq import actor
from taskq.retry import RetryPolicy


@actor(retry=RetryPolicy(kind="transient", max_attempts=5))
async def my_actor(payload: Payload) -> Result: ...
```

### `"indefinite"`

Retries forever: `max_attempts` is ignored. Use it for jobs that must eventually
succeed, such as eventually-consistent syncs. The stored row still carries the
configured `max_attempts`, but it is inert; the admin UI shows it with a dash instead of a
number so the row does not advertise a budget it is not enforcing.

The only stopping condition is the `schedule_to_close` deadline, enforced in SQL at
the retry write and by the leader's deadline sweep for queued jobs. Either path
produces `Fail(error_class="DeadlineExceeded")`.

`time_budget` is the recommended bound, because it avoids computing an absolute
timestamp at enqueue time: the enqueue path passes it as an interval so
`schedule_to_close = clock_timestamp() + time_budget` is computed at insert time.

```python no-exec - fragment, names bound by an earlier fence
from datetime import timedelta
from taskq import actor
from taskq.retry import RetryPolicy


@actor(retry=RetryPolicy(kind="indefinite", time_budget=timedelta(hours=2)))
async def sync_data(payload: Payload) -> Result: ...
```

With neither `schedule_to_close` nor `time_budget`, the job retries with no time
limit, and a warning is logged at decoration time.

### `"non_retryable"`

Fails on the first exception, whatever its type. Use it where a retry is harmful,
such as a payment operation whose idempotency lives outside TaskQ.

```python no-exec - fragment, names bound by an earlier fence
from taskq import actor
from taskq.retry import RetryPolicy


@actor(retry=RetryPolicy(kind="non_retryable"))
async def charge_card(payload: Payload) -> Result: ...
```

---

## Backoff algorithms

All formulas use the 1-indexed attempt number `N`. The raw value is then jittered and
capped globally.

### `"exponential"` (default)

```
raw = min(cap, base × 2^(N-1))
```

| Attempt | base=5s, cap=1h, jitter=0 |
|---|---|
| 1 | 5s |
| 2 | 10s |
| 3 | 20s |
| 4 | 40s |
| 5 | 1m 20s |
| 6 | 2m 40s |

### `"linear"`

```
raw = min(cap, base × N)
```

| Attempt | base=5s, cap=1h, jitter=0 |
|---|---|
| 1 | 5s |
| 2 | 10s |
| 3 | 15s |
| 4 | 20s |
| 5 | 25s |
| 6 | 30s |

### `"fixed"`

```
raw = base   (ignores attempt number)
```

| Attempt | base=5s, cap=1h, jitter=0 |
|---|---|
| 1-6 | 5s |

### Jitter

Jitter is multiplicative and symmetric:

```
delay = raw × uniform(1 - jitter, 1 + jitter)
```

The band `[raw × (1 − jitter), raw × (1 + jitter)]` is fitted under `effective_cap`
before the draw, so the result always lies in `[0, effective_cap]`. With the default
`jitter=0.2`, a raw 10 s delay becomes 8 s to 12 s.

At the cap the band is one-sided: once the curve saturates (the default exponential
policy from attempt 11 on, any `fixed` or `linear` policy whose base reaches the cap,
or a curve above `max_retry_backoff`), the delay is drawn from `[cap × (1 − jitter),
cap]`, for example 48 to 60 minutes. The cap bounds the band, not the drawn value:
clamping the drawn value would collapse half a cohort onto the cap exactly, and those
are the retries most likely to follow a fleet-wide event.

Full jitter (`uniform(0, raw)`) is deliberately not used: it collapses toward zero on
attempt 1 and causes thundering herds for high-volume actors. Multiplicative jitter
preserves the expected delay while spreading retries. With `jitter=0.0` the raw delay
is returned exactly.

Jitter spreads the computed curve only. An explicit `RetryOverride.delay`, such as a
server's `Retry-After` value, is honored exactly with no draw: drawing ±20% over a
server's horizon would schedule retries before it. A fleet that wants spread on a hint
applies it in its own classifier.

### Global ceiling: `max_retry_backoff`

The worker caps `policy.cap` globally:

```
effective_cap = min(policy.cap, settings.max_retry_backoff)
```

`WorkerSettings.max_retry_backoff` defaults to 24 hours, so a misconfigured
`cap=timedelta(days=365)` cannot strand a job for a year without visibility. Large
exponents are safely clamped before any `timedelta` construction, so Python's
arbitrary-precision integers never overflow.

---

## Non-retryable exceptions

`PayloadValidationError` is always non-retryable: it fails immediately with
`error_class="PayloadValidationError"`. `RateLimitCostError` and its subclass
`RateLimitCostExceededError` (per-job variable cost on keyed rate limits, see
[Rate limiting](rate-limiting.md#per-job-variable-cost)) are likewise always
non-retryable: the cost derives from the payload, so a re-run reproduces it, and a
cost above the bucket's capacity can never be admitted. Both are checked before the
`retry_classifier` hook, so a hook cannot turn them back into retries.

`non_retryable_exceptions` is a tuple on the actor configuration. Subclasses match
through `isinstance`, so listing `ValueError` also catches `MyValueError(ValueError)`.
The hook is set through `@actor(non_retryable_exceptions=..., retry_classifier=...,
on_retry_exhausted=..., on_retry_exhausted_timeout=...)`.

!!! danger "Do not classify HTTP status codes by `4xx` / `5xx`: 429 is a 4xx"
    "Client errors are our bug, so never retry them" is intuitive and wrong.
    `429 Too Many Requests` is a 4xx and is the single most important status to
    retry: classifying it non-retryable permanently fails work that would have
    succeeded seconds later, silently, with a plausible error message. `408 Request
    Timeout` is the same trap.

    Classify by status rather than by class:

    | Status | Treat as | Why |
    |---|---|---|
    | `429`, `408` | Retryable (`"indefinite"`, honouring `Retry-After`) | Transient: the request is fine, the timing is not |
    | Other `4xx` (`400`, `401`, `403`, `404`, `422`) | Non-retryable | The request itself is wrong; retrying reproduces it |
    | `5xx` | Retryable (`"transient"` with a bounded budget) | Server-side, usually recovers |

    A blanket `non_retryable_exceptions=(HttpClientError,)` cannot express this,
    because the distinction is per instance. Use a
    [`retry_classifier`](#retry_classifier-hook-per-instance-retry-overrides).

    The mirrored mistake costs as much: retrying `401` or `404` with a `"transient"`
    policy burns the whole budget on a request that can never succeed, and on an
    authentication failure can trip the provider's abuse protection.

---

## `retry_classifier` hook: per-instance retry overrides

`non_retryable_exceptions` and `RetryPolicy.kind` classify by exception type.
Sometimes one type needs different behavior per instance: a 429 should wait, a 404
should fail, and a 500 should retry with a bounded budget, all while honoring a
server-provided `Retry-After` as the delay.

```python
type RetryClassifierHook = Callable[[BaseException, int], RetryOverride | None]
```

The hook receives `(exception, attempt)` for every exception that survives the
`non_retryable_exceptions` and `PayloadValidationError` checks. Return `None` to fall
back to the static policy, or a `RetryOverride(kind=..., delay=...)` to refine this
occurrence. Both fields are optional.

```python no-exec - fragment, names bound by an earlier fence
from datetime import timedelta
from taskq import actor
from taskq.retry import RetryOverride, RetryPolicy


class HttpStatusError(Exception):
    def __init__(self, status_code: int, retry_after: float | None = None) -> None:
        self.status_code = status_code
        self.retry_after = retry_after
        super().__init__(f"HTTP {status_code}")


def classify_http_error(exc: BaseException, attempt: int) -> RetryOverride | None:
    if not isinstance(exc, HttpStatusError):
        return None

    if exc.status_code == 429:
        delay = timedelta(seconds=exc.retry_after) if exc.retry_after is not None else None
        return RetryOverride(kind="indefinite", delay=delay)

    if exc.status_code == 404:
        return RetryOverride(kind="non_retryable")

    if exc.status_code >= 500:
        return RetryOverride(kind="transient")

    return None


@actor(
    retry=RetryPolicy(kind="transient", max_attempts=5),
    retry_classifier=classify_http_error,
)
async def call_partner_api(payload: Payload) -> Result: ...
```

**Precedence.** `non_retryable_exceptions` and the built-in unconditional-failure
classes are checked before the hook and always win: `PayloadValidationError`, a
pydantic `ValidationError` from payload decoding, `ResultTooLarge`, `UnencodableValue`,
`IsolatedPayloadTooLargeError`, `IsolatedResultValidationError`, and
`RateLimitCostError` (`RateLimitCostExceededError` included).

!!! note "Execution boundary for `@actor(isolate=True)` sync actors"
    For process-isolated sync actors, `retry_classifier` runs inside the isolated
    child interpreter against the live exception, before it is scrubbed and framed
    back to the parent. Parent-process in-memory state (circuit breakers, counters,
    cached clients, module globals) is not shared with it. A mid-flight child crash
    (`IsolatedProcessCrashedError`) bypasses the hook and follows the static policy.

!!! note "A broken hook cannot crash the retry pipeline"
    If `retry_classifier` raises, `decide_after_failure` catches and logs it at
    WARNING and falls back to the static policy as if the hook returned `None`.

**`max_retry_backoff` still clamps an override delay**, so a malformed
`Retry-After: 999999999` cannot strand a job past the worker-wide ceiling.

### `JobRetryState`: the row projection behind classification

Before classification the failure path projects the row into a `JobRetryState`
(`taskq.retry`, re-exported from `taskq`), the `NamedTuple` `decide_after_failure`
consumes:

```python
from datetime import timedelta

from taskq import JobRetryState

# What the failure path projects from the job row before classification
# (illustrative values; TaskQ constructs this from the row itself):
state = JobRetryState(
    attempt=2,  # 1-based; the hook receives this as its second argument
    max_attempts=5,  # row-stored; authoritative over the @actor literal
    retry_kind="transient",  # row-stored kind the policy is reconstructed from
    schedule_to_close=None,  # observability only: the SQL deadline guard arbitrates
    start_to_close=timedelta(seconds=30),  # reserved for per-attempt enforcement
)
print(state.attempt, state.max_attempts, state.retry_kind)
```

Two fields are not classification inputs. `schedule_to_close` is carried for
observability (the SQL guard in `mark_failed_or_retry` is the single deadline
arbiter), and `start_to_close` is reserved for per-attempt enforcement at the
consumer. The row's `max_attempts` and `retry_kind` are authoritative over the
`@actor` literal; a mismatch is re-validated loudly rather than silently trusted.

### Composing classifiers

Two helpers compose classifiers: `compose_retry_classifiers` and
`rate_limit_aware_classifier`, both in `taskq.retry` and re-exported from `taskq`.

```python no-exec - fragment, names bound by an earlier fence
from taskq import actor, rate_limit_aware_classifier
from taskq.retry import RetryPolicy, compose_retry_classifiers


@actor(
    retry=RetryPolicy(kind="transient", max_attempts=5),
    retry_classifier=compose_retry_classifiers(
        classify_http_error,  # your domain classifier first...
        rate_limit_aware_classifier,  # ...the built-in as the catch-all
    ),
)
async def call_partner_api(payload: Payload) -> Result: ...
```

**First override wins, so order matters.** Each classifier runs in order; the first
to return a `RetryOverride` decides and later ones are not consulted. A `None` falls
through, and when every classifier returns `None` the declared policy governs. Put
the most specific classifier first.

**A broken classifier is isolated.** One that raises is logged at WARNING and skipped,
and one that returns a non-`RetryOverride` value is logged and skipped too; the
composition continues with the next classifier. `KeyboardInterrupt` and
`asyncio.CancelledError` are never classifier outcomes. Calling
`compose_retry_classifiers()` with no arguments returns a hook that always returns
`None`.

**`rate_limit_aware_classifier` fixes the 429-burns-the-budget trap.** With a
declared `transient` policy, each 429 spends one attempt: at the defaults a sustained
rate limit kills the job after about 15 seconds. A rate limit means "wait it out",
which only `indefinite` provides. The built-in recognizes:

- TaskQ's `ReservationUnavailable` raised with `source="rate_limit"` (a shared
  limiter's denial surfacing in the actor's frame). A `source="reservation"` denial
  is a concurrency-slot condition and is not recognized.
- Common HTTP 429 duck-types, with no import required: `.response.status_code == 429`
  (httpx, requests), `.response.status == 429` or a bare `.status == 429` (aiohttp),
  or a bare `.status_code == 429`.
- An exception whose class is literally named `RateLimitError` (openai/anthropic-style
  SDKs), even without HTTP attributes. This is the loosest signal: an unrelated error
  that merely carries the name is overridden too. Claim such a class in your own
  classifier first, or rename it.

Everything else returns `None`, so a 500 keeps its bounded budget and a 404 its
non-retryable verdict. On a claimed 429 with a parsed hint, the override carries that
delay exactly (no jitter; `max_retry_backoff` caps it and `MIN_DEFERRAL_INTERVAL`
floors it). With no usable hint it sets `kind="indefinite"` alone and the declared
policy's curve decides when.

**The claim is configurable** with
`make_rate_limit_aware_classifier(claim_kind=..., *, max_rate_limited_attempts=...)`:

- `claim_kind="indefinite"` (default): the built-in as documented. Pair it with
  `max_rate_limited_attempts=N` (a positive `int`) to promote attempts `1..N-1` to
  `kind="indefinite"` and fall back to the static policy from attempt `N` onward.
  All spent attempts count, including earlier non-429 failures and crash reclaims.
- `claim_kind="transient"`: `RetryOverride(kind="transient")`, with `delay=hint` when
  the server sent one. `max_attempts` stays the stopper and the hint sets when.
- `claim_kind=None`: never claims, the identity for composition.

Invalid combinations raise `ValueError` at construction: an unknown `claim_kind`, a
non-int or `< 1` ceiling, or a ceiling passed with `claim_kind="transient"` or
`None`.

```python no-exec - fragment, names bound by an earlier fence
from taskq import actor, make_rate_limit_aware_classifier
from taskq.retry import RetryPolicy


@actor(
    retry=RetryPolicy(kind="transient", max_attempts=3),
    retry_classifier=make_rate_limit_aware_classifier(max_rate_limited_attempts=10),
)
async def call_rate_limited_api(payload: Payload) -> Result: ...
```

!!! danger "Without a ceiling or deadline, `kind=\"indefinite\"` retries forever"
    `kind="indefinite"` has no attempt ceiling. Its stopper is `schedule_to_close`,
    and a `transient` actor never has one: `retry.time_budget` is only stamped for
    actors declared `kind="indefinite"` (setting it on a `transient` actor warns
    `actor-config-time-budget-ignored` and is dropped at enqueue). Composing the
    uncapped built-in into a `transient` actor therefore means a sustained 429 storm
    retries that job forever, with no warning at registration or override time.

    Give such an actor a stopping condition: cap the override with
    `make_rate_limit_aware_classifier(max_rate_limited_attempts=N)`, use the bounded
    transient mode, declare the actor `kind="indefinite"` with a `time_budget`, bound
    the 429s with a domain classifier registered before the built-in, or pass
    `schedule_to_close=` per enqueue.

### Reading the server's hint

On a claimed signal the built-in reads the delay hint, duck-typed with no import:
`exception.response.headers` (httpx, requests) and a bare `exception.headers`
(aiohttp or any exception carrying headers). Both `retry-after` and `x-retry-after`
are read case-insensitively; the standard header wins when both are present. Values
are parsed as decimal-fraction seconds (`"120"`, `"0.5"`) and HTTP dates (RFC 9110
IMF-fixdate, through `email.utils.parsedate_to_datetime`).

| Signal | Override returned | What bounds it |
|---|---|---|
| `429` with a positive parsed hint | `indefinite` with `delay` | The delay is honored exactly (no draw), `max_retry_backoff` clamps it, `MIN_DEFERRAL_INTERVAL` floors it, and `schedule_to_close` still terminates the job |
| `429` with no hint header | `indefinite`, no `delay` | The declared curve (`jitter`, `cap`, `max_retry_backoff`); `schedule_to_close` terminates |
| `429` with a hint of `0`, negative, or unparsable | `indefinite`, no `delay` | Same as above: garbage degrades the delay, never the classification |
| `RateLimitError`-named exception | Per the rows above | Same bounds |

A garbage hint never degenerates the loop: the declared curve keeps computing when,
and the job's deadline keeps deciding whether. A finite hint beyond any sane horizon
is honored and clamped to `max_retry_backoff`.

The seconds grammar is a closed decimal fraction: `"120"` and `"0.5"` parse; a comma
decimal, scientific notation, a sign, an underscore separator, non-ASCII digits,
embedded whitespace, and everything unparsable fall back to the curve.

A fleet that wants spread on a hint applies it in its own classifier:

```python
import random
from datetime import timedelta

from taskq.retry import RetryOverride, apply_jitter, rate_limit_aware_classifier

_spread_rng = random.Random()


def spread_rate_limit_hint(exc: BaseException, attempt: int) -> RetryOverride | None:
    """The built-in's recognition, plus opt-in fleet-spread on the hint."""
    override = rate_limit_aware_classifier(exc, attempt)
    if override is not None and override.delay is not None:
        return RetryOverride(
            kind=override.kind,
            delay=apply_jitter(override.delay, 0.2, _spread_rng),
        )
    return override


class Http429Error(Exception):
    status_code = 429
    headers = {"Retry-After": "10"}


spread = spread_rate_limit_hint(Http429Error(), 1)
assert spread is not None and spread.delay is not None
assert spread.kind == "indefinite"
assert timedelta(seconds=8) <= spread.delay <= timedelta(seconds=12)

# register the wrapper instead of the bare built-in:
#     retry_classifier=spread_rate_limit_hint
```

### The common shapes: `failure_taxonomy_classifier`

Where the built-in owns one signal with dedicated semantics, `failure_taxonomy_classifier`
(a factory) covers the mundane taxonomy:

- **Transient:** connection-class errors (the builtin `ConnectionError` family),
  `TimeoutError` (`socket.timeout`, `asyncio.TimeoutError`), an exact class name in
  `DEFAULT_TRANSIENT_EXCEPTION_NAMES` (`httpx.ReadTimeout`, `requests.ConnectTimeout`,
  `aiohttp.ServerTimeoutError`, urllib3/botocore timeout shapes), and HTTP `5xx`,
  `408`, `425`.
- **Non-retryable:** any other `4xx`.
- **`None`:** everything else, deferring to the declared policy. Over-claiming is the
  failure mode this avoids.

The matching rule is exact curated names by default. `infer_timeout_by_suffix=True`
claims `transient` for any class name ending in `Timeout` or `TimeoutError`. Its
documented cost is `pymongo.errors.ExecutionTimeout`: the server killed an operation
for exceeding `maxTimeMS`, and re-running the same query fails deterministically.
Under the default exact-name matching the taxonomy returns `None` for it.

The defaults are module constants in `taskq.retry`: `DEFAULT_TRANSIENT_STATUSES`
(`408`, `425`, `5xx`), `DEFAULT_NON_RETRYABLE_STATUSES` (the `4xx` band minus
`{408, 425, 429}`), `DEFAULT_TRANSIENT_EXCEPTION_NAMES`, and
`DEFAULT_EXCLUDED_EXCEPTION_NAMES` (empty). `429` is deliberately carved out of the
non-retryable band, so the taxonomy composes safely with the rate-limit built-in in
either order.

```python
from taskq.retry import (
    DEFAULT_TRANSIENT_EXCEPTION_NAMES,
    RetryOverride,
    compose_retry_classifiers,
    failure_taxonomy_classifier,
    rate_limit_aware_classifier,
)

composed = compose_retry_classifiers(
    rate_limit_aware_classifier,  # 429s, Retry-After hints
    failure_taxonomy_classifier(),  # connection/timeout/5xx/4xx shapes
)
taxonomy = failure_taxonomy_classifier(
    transient_status=frozenset({408, 425, *range(500, 600)}),
    include_names=DEFAULT_TRANSIENT_EXCEPTION_NAMES | {"VendorFlake"},
    exclude_names={"ReadTimeout"},
)


class VendorFlake(Exception):
    pass


class ConnectTimeout(Exception):
    pass


class ReadTimeout(Exception):
    pass


assert taxonomy(VendorFlake(), 1) == RetryOverride(kind="transient")
assert taxonomy(ConnectTimeout(), 1) == RetryOverride(kind="transient")
assert taxonomy(ReadTimeout(), 1) is None
```

Precedence: `exclude_names`, then transient signals (connection class, `TimeoutError`
`isinstance`, the name include-set, the opt-in suffix inference, `transient_status`),
then `non_retryable_status`, then `None`. `exclude_names` outranks everything,
including the suffix flag. A status in both sets is treated as transient, because
"retry later" is the safer wrong answer. Passing a set replaces the default entirely;
there is no implicit merge.

The taxonomy never returns `indefinite`: every claim is `transient` or
`non_retryable`, and `None` defers. Composing it needs no deadline argument.

### Three ways to stop 429s from retrying indefinitely

The built-in gives 429s an `indefinite` override because a rate limit usually means
"wait it out". That is a default, not a requirement, and none of the ways out is
silent:

1. **Do not compose the built-in.** Nothing registers it for you. Leaving it out
   restores the default `transient` trap: a sustained 429 burns the budget in about
   15 seconds. Take this only when "give up quickly on 429s" is the intent.
2. **Claim 429 in your taxonomy's `transient_status`.** Run the taxonomy without the
   built-in and claim the 429s as bounded-transient yourself:

   ```python no-exec - illustrative snippet; Http429Error stands in for your client's error
   from taskq.retry import failure_taxonomy_classifier

   taxonomy = failure_taxonomy_classifier(
       transient_status=frozenset({408, 425, 429, *range(500, 600)}),
   )
   taxonomy(Http429Error(), 1)  # -> RetryOverride(kind="transient")
   ```

   Passing the set replaces the defaults, so spell out the whole set. Composed with
   the built-in, the taxonomy must come first or the built-in's claim wins. The
   purpose-built forms are `make_rate_limit_aware_classifier(claim_kind="transient")`
   and `make_rate_limit_aware_classifier(max_rate_limited_attempts=N)`; both keep
   `Retry-After` sniffing.
3. **Register your own classifier first.** Composition order is the general escape:
   any classifier that claims 429s before the built-in wins the short-circuit.

   ```python no-exec - illustrative snippet; my_rate_limit_fence is your own classifier
   from taskq.retry import compose_retry_classifiers, rate_limit_aware_classifier

   hook = compose_retry_classifiers(
       my_rate_limit_fence,  # claims 429s on your terms
       rate_limit_aware_classifier,  # never consulted for a 429 yours claimed
   )
   ```

Retrying at exactly the server's `Retry-After`, with no spread, is the default:
an explicit override delay is never jittered. `jitter=0.0` on the declared policy
still silences the computed curve's jitter for deterministic suites.

---

## `schedule_to_close` interaction

`schedule_to_close` is the absolute deadline for the whole job, all attempts
included. It is not arbitrated in Python: the retry write itself refuses to schedule
past it, so the database clock is the single authority.

- If `clock_timestamp() + retry_delay` would land past the deadline, the job fails
  with `error_class="DeadlineExceeded"` instead of retrying.
- Queued jobs (`pending` or `scheduled`) past the deadline are failed by the leader's
  deadline sweep, and expired pending jobs are never dispatched.

The same guards gate `Snooze` and `RetryAfter` reschedules. A running attempt is never
killed by `schedule_to_close`; the deadline arbitrates future dispatches only, so an
attempt that finishes after the deadline still succeeds. This applies to every retry
kind, `indefinite` included.

```python no-exec - fragment, names bound by an earlier fence
from datetime import UTC, datetime, timedelta
from taskq.client import JobsClient

await client.enqueue(
    my_actor,
    payload,
    schedule_to_close=datetime.now(UTC) + timedelta(hours=4),
)
```

See [Jobs & clients](jobs-clients.md) for the full `enqueue` signature.

---

## `start_to_close` vs `schedule_to_close` {#7-start_to_close-vs-schedule_to_close}

These sound like the same timeout and bound different things. Mixing them up produces
either jobs that never give up or jobs cut off mid-budget.

| | `schedule_to_close` | `start_to_close` |
|---|---|---|
| **Scope** | The job's whole retry lifetime, across all attempts | A single attempt's execution |
| **Type** | `datetime` (absolute deadline) | `timedelta` (duration) |
| **Question** | "When should this job give up entirely?" | "How long may one run take before we stop it and retry (or not)?" |
| **Enforced by** | SQL guards on the retry, snooze, and retry-after writes, dispatch exclusion, and the leader's deadline sweep | `asyncio.wait_for` around one actor invocation, at the consumer |
| **When it fires** | The job fails permanently with `DeadlineExceeded`, whatever budget remains | That attempt is cancelled and treated as a `TimeoutError` failure through the normal classifier; the job may retry or fail |

`schedule_to_close` caps the whole job; `start_to_close` caps each attempt. A job can
hit its per-attempt timeout three times and still retry a fourth, as long as
`max_attempts` and `schedule_to_close` allow it.

One sync-actor caveat: the timeout cancels the await, never a sync `def` actor's
executor thread. Before the retry write re-pends the row, the consumer waits on the
thread's tracked exit handle, bounded by the exit-wait budget, and defers the retry
behind the release hold when the thread outlives that window. See the no-concurrent-run
promise in [architecture.md](../architecture.md).

### Precedence chain

The effective `start_to_close` for an attempt is the first value found:

1. **Per-enqueue override:** `client.enqueue(ref, payload, start_to_close=...)`.
2. **Actor default:** `@actor(start_to_close=...)`.
3. **Worker-wide fallback:** `WorkerSettings.default_start_to_close`
   (`TASKQ_DEFAULT_START_TO_CLOSE`).
4. **Unbounded:** nothing set means no execution timeout.

```python no-exec - fragment, names bound by an earlier fence
from datetime import timedelta
from taskq import actor
from taskq.client import JobsClient


# 2. Actor default: every attempt gets at most 2 minutes.
@actor(start_to_close=timedelta(minutes=2))
async def render_thumbnail(payload: Payload) -> Result: ...


# 1. Per-enqueue override: this call gets 30 seconds instead.
await client.enqueue(
    render_thumbnail,
    payload,
    start_to_close=timedelta(seconds=30),
)
```

```bash
# 3. Worker-wide fallback: applies only where nothing else sets a value.
export TASKQ_DEFAULT_START_TO_CLOSE=5m
```

The worker-wide default gives every actor on that worker a safety-net budget per
attempt, so a hung or looping actor cannot hold a coroutine slot forever. Override it
only for actors that genuinely need more or less.

---

## `on_retry_exhausted` hook

```python
type OnRetryExhausted = Callable[[JobRow, BaseException], Awaitable[None] | None]
```

When a job exhausts its budget and transitions to `failed`, the consumer invokes this
hook with the persisted `JobRow` and the exception that caused the final failure.

- A coroutine return value is awaited under `asyncio.wait_for` with a timeout of
  `on_retry_exhausted_timeout` seconds (default `3.0`).
- `TimeoutError` and every other exception from the hook are caught and logged at
  WARNING; they never reach the consumer loop.
- A `WorkerOwnershipMismatch` during the terminal `mark_failed_or_retry` write skips
  the hook entirely.

`job_row.payload` is a raw `dict[str, object]`, so re-validate it if you need a typed
payload:

```python no-exec - fragment, names bound by an earlier fence
typed_payload = actor_ref.payload_type.model_validate(job_row.payload)
```

The hook is not the redrive path. The same terminal write has already opened a
dead-letter episode, and re-enqueueing from the hook competes with the operator verb
that owns the decision: a human who redrives after the hook already re-ran the work
gets two live copies. Use the hook to page a human or forward to alerting, and let
`taskq dlq redrive` be the one redrive.

!!! note "Exception wrapper for `@actor(isolate=True)` sync actors"
    `on_retry_exhausted` and `ErrorReporter.report` run in the parent worker process
    and receive an `IsolatedActorError` wrapper rather than the child's raw exception
    (mid-flight crashes deliver `IsolatedProcessCrashedError`). Inspect
    `exc.remote_error_class` or `job_row.error_class` instead of `isinstance`.

### `on_success` hook

```python
type OnSuccess = Callable[[JobRow, object], Awaitable[None] | None]
```

On success the consumer invokes this hook with the persisted `JobRow` and the actor's
result. The result is typed `object`, because the consumer erases the return type at
that boundary; re-validate it through the actor's `result_adapter` if you need a typed
value:

```python no-exec - fragment, names bound by an earlier fence
typed_result = actor_ref.result_adapter.validate_python(job_row.result)
```

Behaviour mirrors `on_retry_exhausted`: an awaitable return value is awaited under
`on_success_timeout` (default `3.0`), `TimeoutError` and other exceptions are logged
at WARNING, and the hook runs after the transaction commits but before the
state-change event publishes, so a failing hook cannot roll the job back.

```python no-exec - fragment, names bound by an earlier fence
from taskq import actor


async def emit_success_metric(job_row, result) -> None:
    # job_row.result is the type-erased actor return value.
    metrics.counter("jobs.succeeded").add(1, actor=job_row.actor)


@actor(on_success=emit_success_metric, on_success_timeout=5.0)
async def process_order(payload: OrderPayload) -> OrderResult: ...
```

---

## Control-flow signals

These exceptions are raised inside the actor body to influence scheduling without
going through the retry path.

### `Snooze(delay: timedelta)`

Defined in `taskq.exceptions`. Reschedules the job to `now + delay` without
evaluating the retry policy: the job moves to `scheduled` and the backoff formula is
not consulted.

`Snooze` never exhausts the retry budget. The reschedule refunds the claim's attempt
increment, so `attempt` returns to its pre-claim value and `max_attempts` never moves.
A job can snooze indefinitely; `metadata.snooze_count` exists for visibility. A
negative `delay` raises `ValueError` at construction.

If `now + delay > schedule_to_close`, the backend fails the job immediately with
`error_class="DeadlineExceeded"` and `error_message="schedule_to_close reached before
next dispatch"` instead of rescheduling. If the row already carries an operator's
cancel request, the deferral is refused entirely and the cancel path terminalises the
row: operator intent outranks the deadline.

```python no-exec - fragment, names bound by an earlier fence
from datetime import timedelta
from taskq.exceptions import Snooze


async def poll_invoice(payload: Payload) -> Result:
    invoice = await fetch_invoice(payload.invoice_id)
    if invoice.status == "pending":
        raise Snooze(delay=timedelta(minutes=5))
    return process(invoice)
```

### `RetryAfter(delay: timedelta, *, consume_budget: bool = True)`

Defined in `taskq.exceptions`. Schedules a retry at `now + delay`, bypassing the
backoff formula. Use it when the actor knows the exact wait, such as a `Retry-After`
header.

- `consume_budget=True` (default): the reschedule is gated by the attempt budget like
  a normal retry. With `kind="transient"` and no attempts left, the job fails with
  `error_class="MaxAttemptsExceeded"`.
- `consume_budget=False`: snooze semantics. The reschedule refunds the claim's attempt
  increment, so it can never exhaust the budget.

A negative `delay` raises `ValueError` at construction. `RetryAfter`'s delay is not
clamped by `max_retry_backoff`; only `schedule_to_close` gates it. That differs from a
classifier's `RetryOverride(delay=...)`, which is clamped.

```python no-exec - fragment, names bound by an earlier fence
from datetime import timedelta
from taskq.exceptions import RetryAfter


async def call_api(payload: Payload) -> Result:
    resp = await http.post(...)
    if resp.status == 429:
        retry_after = int(resp.headers.get("Retry-After", 60))
        raise RetryAfter(delay=timedelta(seconds=retry_after))
    return parse(resp)
```

---

## Complete example

An actor combining transient retries, exponential backoff, `Snooze` for a known
maintenance window, and `RetryAfter` for rate limits:

```python
from datetime import timedelta
from pydantic import BaseModel
from taskq import actor
from taskq.retry import RetryPolicy
from taskq.exceptions import Snooze, RetryAfter


class WebhookPayload(BaseModel):
    url: str
    body: dict


class WebhookResult(BaseModel):
    status_code: int


@actor(
    retry=RetryPolicy(
        kind="transient",
        max_attempts=4,
        backoff="exponential",
        base=timedelta(seconds=10),
        cap=timedelta(minutes=10),
        jitter=0.25,
    ),
)
async def deliver_webhook(payload: WebhookPayload) -> WebhookResult:
    resp = await http_post(payload.url, payload.body)
    if resp.status == 503:
        # Known maintenance window: snooze without consuming retry budget.
        raise Snooze(delay=timedelta(minutes=1))
    if resp.status == 429:
        retry_after = int(resp.headers.get("Retry-After", 60))
        raise RetryAfter(delay=timedelta(seconds=retry_after))
    if resp.status >= 500:
        raise RuntimeError(f"Server error: {resp.status}")
    return WebhookResult(status_code=resp.status)
```

Backoff schedule for this policy (jitter=0 for illustration):

| Attempt | Delay before retry |
|---|---|
| 1 | 10s |
| 2 | 20s |
| 3 | 40s |
| 4 (final) | permanent failure |

---

## Quick-reference table

| Scenario | Configuration |
|---|---|
| Retry 3 times with exponential backoff | `RetryPolicy()` (all defaults) |
| Retry 10 times, 30 s linear backoff | `RetryPolicy(max_attempts=10, backoff="linear", base=timedelta(seconds=30))` |
| Retry forever, give up after 4 hours | `RetryPolicy(kind="indefinite", time_budget=timedelta(hours=4))` |
| Never retry | `RetryPolicy(kind="non_retryable")` |
| Fixed 1-minute wait between retries | `RetryPolicy(backoff="fixed", base=timedelta(minutes=1))` |
| Single attempt, no retries | `RetryPolicy(max_attempts=1)` |
| Give exhausted failures an operator queue | Nothing to configure: every terminal `failed` or `crashed` except a workflow `__flow__` root opens a dead-letter episode; redrive it with `taskq dlq redrive <dead_letter_id>` ([cli.md](cli.md#dead-letters)) |

---

## Crash vs. shutdown: what happens to the attempt count

An attempt is spent at claim time: dispatch increments `attempt` when a worker locks
the row. What happens to it when the worker goes away depends on how:

| Event mid-execution | Attempt budget | Audit trail |
|---|---|---|
| **Crash** (SIGKILL, power loss, OOM kill) | Spent; the re-run climbs to the next attempt number | `job_attempts` row with `outcome='crashed'` and `error_class='WorkerCrashed'` (or `'HeartbeatLost'` when the worker is alive but cannot reach Postgres) |
| **Graceful shutdown** (SIGTERM/SIGINT) | Spent; the interrupted attempt did start executing | No attempt row; one `interrupted` state-change event, and `interrupt_count` incremented |

A crash is indistinguishable from the worker vanishing, so the fleet learns about it
from the lease: once `lock_lease` (or the actor's `heartbeat_timeout`) expires without
a heartbeat, the leader's reclaim sweep hands the row back through the job's own
`RetryPolicy`, using the same base, cap, and backoff curve as an application failure,
with jitter derived deterministically from `(job_id, attempt)` so a fleet-wide reclaim
does not resynchronize every job onto one instant. Because the claim already spent the
attempt, that hand-back consumes budget: a plain actor with `max_attempts=3` and two
crashes on a flaky node has one attempt left, and the third crash's reclaim fails the
job whose body ran at most once. Size `max_attempts` for the crashes you expect, or use
`kind="indefinite"` with a `time_budget`.

**A workflow step counts crashes and body failures separately.** For the default
`transient` kind, a step's crashes go through the reclaim gate above: the sweep
re-pends the row only while `attempt < max_attempts`, and every claim advances
`attempt`, including claims whose body raised. Body failures go through the workflow
runner's ladder, which counts the step's `failed` ledger rows (a `start_to_close`
expiry counts as one) and makes the `max_attempts`-th one terminal.

A crashed attempt is never recorded as `failed`, so crashes do not spend the ladder.
The two budgets stack: with `max_attempts=3`, two crashes followed by three body
failures run the body five times, and the step ends `failed` with `attempt=5`. A step
that never holds or defers allows at most `max_attempts - 1` crashes followed by
`max_attempts` body failures, so `2 * max_attempts - 1` executions; a map counts this
per child. Order matters, because body failures advance `attempt` too: two body
failures followed by a crash end the step `crashed` after three executions, with one
failure still on the ladder. On a workflow step, then, one `max_attempts` setting sizes
both budgets, and neither budget caps executions at `max_attempts`.

Three things fall outside that count. A hold is not free on the crash side: each
resume is a claim, so a step that held twice under `max_attempts=3` ends `crashed` on
its first crash. An infrastructure fault in the runner's own bookkeeping after the
body returned re-pends the step with no `attempt` ceiling and records the attempt
`crashed`, so an uncached body runs again without spending the ladder (the re-run is
still a claim, so it spends crash headroom). A manual `taskq flows retry` re-arms a
failed node without resetting either count, so a node whose ladder ran out gets one
more body attempt and no crash headroom.

The other kinds differ: a `permanent` step runs once, since its first crash or body
failure is terminal. `indefinite` is not a workflow declaration at all: new workflow
declarations refuse `retry_kind="indefinite"` at decoration and compile time with
`WorkflowPolicyError`, because a workflow row never stamps `schedule_to_close` for the
kind to stop at. A previously persisted legacy `indefinite` row still has no crash
ceiling, while its ladder still stops at the `max_attempts`-th body failure.

A graceful shutdown costs the same budget by a different mechanism: the worker
announces it is leaving, in-flight actors observe the cancel event, and any job still
running when the graces expire is released to the fleet. The interrupted attempt is
spent, not refunded, because it did start executing and refunding would let the re-run
share the attempt epoch with the process still shutting down. The re-run claims the
next attempt number, and `interrupt_count` carries the aggregate. A deploy therefore
trades one attempt of budget for the guarantee that no attempt epoch is shared between
a dying process and its replacement.

The guarantee has a second part: the row's `claim_epoch`, a non-saturating claim
identity bumped by exactly 1 per claim. Worker-owned terminal and hand-back writes
fence on it beside the attempt number, so two claimed executions cannot hold the same
fence even once the displayed `attempt` counter parks at the smallint ceiling. The
cancel ladder's post-commit `mark_abandoned` is the deliberate exception; see
[Architecture: key invariants](../architecture.md#key-invariants).

The heartbeat knobs control how quickly a crash is detected: `heartbeat_interval`,
`lock_lease` (validated against the cascade invariant, 58 s at the defaults), and the
per-actor `heartbeat_timeout`. Tightening them reclaims crashed work sooner at the
cost of reclaiming slow-but-alive workers. See [Workers](workers.md).

---

## Porting a retry budget from another queue library

Attempt counts do not transfer across backoff curves: compare wall-clock coverage, not
attempts. TaskQ's default curve is `base × 2^(N-1)` with `base = 5s`, capped at `cap`
(default 1 h), with ±20% jitter; the crash-reclaim path derives the same band
deterministically from `(job_id, attempt)`. A budget of 25 attempts can span weeks on
one curve and about 15 hours on TaskQ's default. Decide the wall-clock window you want
and set `base`/`cap` (or a `time_budget`) for it. Budget for crashes too: a crashed
worker spends an attempt exactly as a failed actor does (a workflow step keeps the two
budgets apart; see
[Crash vs. shutdown: the attempt count](#crash-vs-shutdown-what-happens-to-the-attempt-count)).

Two more behaviors to know up front. `kind="indefinite"` ignores `max_attempts`
entirely; the row still carries the configured value, rendered with an `(indefinite)`
marker, and the only stopper is `schedule_to_close`. A workflow step is the exception:
new declarations refuse `indefinite`, and a persisted legacy row's body-failure ladder
still stops at the `max_attempts`-th failure.

An exhausted budget does not lose the job. Every transition into terminal `failed` or
`crashed` except a workflow run's `__flow__` root opens a dead-letter episode carrying
the source job's id, attempt, error class, and a structural `dlq_reason`. The
[Dead letters](dead-letters.md) guide covers capture, reason precedence,
`vanilla` versus `workflow_node` ownership, triage, redrive clone semantics and
source exclusion, discard, and pruning.

The `on_retry_exhausted` hook and the worker's `ErrorReporter` remain the hooks for
external alerting and fan-out; they are not the redrive path. See
[cli.md: `taskq dlq`](cli.md#dead-letters) for the operator commands.

---

## Workflows: the ladder inside a fan-out

A workflow node's retry ladder takes the `max_attempts` and retry-kind knobs this
guide documents, but it counts failed attempts only, so crashes are budgeted apart
(see [Crash vs. shutdown: the attempt count](#crash-vs-shutdown-what-happens-to-the-attempt-count)).
The fork declares `max_attempts` and `retry_kind` per fan-out, and the map's children
retry in place (same row, same arbiter tuple). New workflow declarations accept only the
finite kinds (`transient`, `non_retryable`, and the legacy alias `permanent`);
`indefinite` is refused at decoration and compile time, and only a previously
persisted legacy row keeps that vocabulary.

Workflow-specific rules compose on top:

- **Ladder retries emit no workflow terminal.** A child mid-ladder decrements nothing,
  cascades nothing, and fans in nothing; the join's counter moves only at exhaustion.
  See [workflows.md](workflows.md#the-failed-parent-propagation).
- **At exhaustion the failure resolves per the edge's declared policy.** `fail_closed`
  (the default) peer-cancels running siblings and fails the flow; `collect` fans the
  failure in as a `FailureInfo` item, with the full attempt history, and the join fires
  with the partial result. See
  [workflows.md's failure section](workflows.md#the-failed-parent-propagation).

---

## See also

- [Dead letters](dead-letters.md): capture, reason precedence, triage, redrive, discard, and pruning
- [Actors](actors.md): the full `@actor` decorator reference
- [Workers](workers.md): `max_retry_backoff`, `default_start_to_close`, heartbeat knobs
- [Jobs & clients](jobs-clients.md): `schedule_to_close`, `start_to_close`, enqueue options
- [Ops](ops.md): timeout policy by workload class and failure classification
- [API reference: retry](../api-reference/retry.md): classifiers, backoff, hook invokers
