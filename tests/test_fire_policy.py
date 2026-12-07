"""Behaviour of the neutral fire-policy projection (:mod:`taskq._fire_policy`).

The worker bootstrap projects each registered actor's declared fire defaults
once, and the cron tick stamps them onto every fire.  These tests drive the
projection from real ``@actor(...)`` declarations, the only producer, so a
declaration field that stops reaching the policy fails here instead of
silently downgrading scheduled jobs relative to client enqueues.
"""

from datetime import timedelta

import pytest

from taskq._fire_policy import ActorFirePolicy, project_actor_fire_policy
from taskq.actor import ActorRef, actor
from taskq.retry import RetryPolicy
from taskq.testing.actor import EmptyPayload


def _declare(retry: RetryPolicy) -> ActorRef[EmptyPayload, None]:
    @actor(
        name="declared_actor",
        singleton=True,
        max_pending=4,
        priority=3,
        start_to_close=timedelta(minutes=2),
        retry=retry,
    )
    async def declared_actor(payload: EmptyPayload) -> None:
        pass

    return declared_actor


@pytest.mark.parametrize(
    ("retry", "expected_interval"),
    [
        (
            RetryPolicy(kind="indefinite", time_budget=timedelta(hours=2)),
            timedelta(hours=2),
        ),
        (RetryPolicy(kind="indefinite"), None),
        (
            RetryPolicy(kind="transient", time_budget=timedelta(hours=2)),
            None,
        ),
        (
            RetryPolicy(kind="non_retryable", time_budget=timedelta(hours=2)),
            None,
        ),
    ],
    ids=[
        "indefinite-budget",
        "indefinite-without-budget",
        "transient-budget-ignored",
        "non-retryable-budget-ignored",
    ],
)
def test_actor_fire_policy_projection_matches_declaration(
    retry: RetryPolicy, expected_interval: timedelta | None
) -> None:
    """Every declared fire default reaches the policy, and the schedule-to-
    close interval is the indefinite retry budget only: a finite kind's
    ``time_budget`` is meaningless (the declaration already warns it is
    ignored) and must not become a server-side deadline."""
    policy = project_actor_fire_policy(_declare(retry))

    assert policy == ActorFirePolicy(
        singleton=True,
        max_pending=4,
        priority=3,
        start_to_close=timedelta(minutes=2),
        schedule_to_close_interval=expected_interval,
    )
