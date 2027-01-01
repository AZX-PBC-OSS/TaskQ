"""Public cancellation-safe await helpers.

Use :func:`shield_until_complete` when the caller owns an operation that must
finish before its resources are closed. Use :func:`shield_with_retrieval`
when cancellation may detach the operation but its eventual failure must
still be retrieved and logged.
"""

from taskq._shield import shield_until_complete, shield_with_retrieval

__all__ = ["shield_until_complete", "shield_with_retrieval"]
