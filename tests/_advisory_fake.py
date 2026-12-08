"""Shared advisory-lock verdict state machine for fake test connections."""

from __future__ import annotations


class AdvisoryLockState:
    """Tracks reentrant session advisory lock holds for ``pg_try_advisory_lock``
    and ``pg_advisory_unlock`` queries.

    Returns ``True``/``False`` when *sql* matches an advisory-lock operation, or
    ``None`` otherwise so each test double can match its own expected SQL and
    fail closed on unmatched queries.
    """

    def __init__(self, *, fail_first_attempts: int = 0) -> None:
        self.holds: int = 0
        self.try_attempts: int = 0
        self._remaining_failures: int = fail_first_attempts

    def handle_fetchval(self, sql: str) -> bool | None:
        """Evaluate an advisory-lock ``fetchval`` query, or return ``None`` if unmatched."""
        if "pg_try_advisory_lock" in sql:
            self.try_attempts += 1
            if self._remaining_failures > 0:
                self._remaining_failures -= 1
                return False
            self.holds += 1
            return True
        if "pg_advisory_unlock" in sql:
            if self.holds > 0:
                self.holds -= 1
                return True
            return False
        return None
