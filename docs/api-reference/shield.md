# Cancellation shields

`taskq.shield` provides two cancellation policies for asynchronous operations:

- `shield_until_complete` keeps the caller responsible for the operation. It
  waits for completion and then re-raises a cancellation received while waiting.
- `shield_with_retrieval` follows `asyncio.shield`: cancellation returns to the
  caller immediately, while a callback retrieves and logs a later failure from
  the detached operation.

Neither helper adds a timeout. Use the operation's own timeout or shutdown
budget when a bound is required.

::: taskq.shield
