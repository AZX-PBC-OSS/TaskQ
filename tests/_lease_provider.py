"""A ``PgCredentialProvider`` double whose granted lease the test controls.

Several consumer-lifecycle tests build a real provider-backed factory, let it
issue one lease, then change the lease the next build receives and observe
what the consumer's schedule reports about the resource still serving.
"""

from __future__ import annotations

from taskq.auth import PgCredential

__all__ = ["LeaseProvider"]


class LeaseProvider:
    """Issues a username-bearing credential carrying the test's lease TTL."""

    def __init__(self, lease_duration: float | None) -> None:
        self.lease_duration = lease_duration
        self.fetch_calls = 0

    async def get_pg_credential(self) -> PgCredential:
        self.fetch_calls += 1
        return PgCredential(
            password=f"pw-{self.fetch_calls}",
            username=f"v-{self.fetch_calls}",
            lease_duration=self.lease_duration,
        )
