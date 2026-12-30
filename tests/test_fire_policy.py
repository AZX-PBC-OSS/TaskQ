"""Behaviour of the neutral fire-policy projection (:mod:`taskq._fire_policy`).

The worker bootstrap projects each registered actor's declared fire defaults
once, and the cron tick stamps them onto every fire.  These tests drive the
projection from real ``@actor(...)`` declarations, the only producer, so a
declaration field that stops reaching the policy fails here instead of
silently downgrading scheduled jobs relative to client enqueues.

The second half pins the stored-row precedence the three server-side fire
paths share: a non-NULL ``actor_config`` column is the operator's answer (a
stored ``0`` priority or ``()`` tag tuple included), and only a NULL column
falls back to the declaration, because a standalone Admin UI deployment has no
registry to project and must still fire with the synced defaults.
"""

from datetime import timedelta
from types import SimpleNamespace

import pytest

from taskq._fire_policy import (
    ActorFireConfig,
    ActorFirePolicy,
    ActorFirePolicyLike,
    build_fire_enqueue_args,
    missing_fire_policy_fields,
    project_actor_fire_policy,
    snapshot_actor_fire_policies,
)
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
        tags=["nightly", "billing"],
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
        tags=("nightly", "billing"),
    )


def _stored_config(
    *, priority: int | None = None, tags: tuple[str, ...] | None = None
) -> ActorFireConfig:
    return ActorFireConfig(
        queue="default",
        max_attempts=3,
        retry_kind="transient",
        default_priority=priority,
        actor_tags=tags,
    )


def _fire(
    config: ActorFireConfig, policy: ActorFirePolicyLike | None
) -> tuple[int, tuple[str, ...]]:
    args = build_fire_enqueue_args(
        actor="declared_actor",
        payload={},
        config=config,
        policy=policy,
        scheduled_at=None,
        metadata={},
    )
    return args.priority, args.tags


_DECLARED = ActorFirePolicy(priority=7, tags=("nightly",))


@pytest.mark.parametrize(
    ("config", "policy", "expected"),
    [
        pytest.param(
            _stored_config(priority=0, tags=()),
            _DECLARED,
            (0, ()),
            id="stored-zero-and-empty-tags-win",
        ),
        pytest.param(
            _stored_config(priority=9, tags=("billing",)),
            _DECLARED,
            (9, ("billing",)),
            id="stored-values-win-over-the-declaration",
        ),
        pytest.param(
            _stored_config(priority=9),
            _DECLARED,
            (9, ("nightly",)),
            id="stored-priority-with-tags-null",
        ),
        pytest.param(
            _stored_config(tags=()),
            _DECLARED,
            (7, ()),
            id="stored-empty-tags-with-priority-null",
        ),
        pytest.param(
            _stored_config(priority=9, tags=("billing",)),
            None,
            (9, ("billing",)),
            id="stored-values-with-no-policy",
        ),
        pytest.param(
            _stored_config(),
            _DECLARED,
            (7, ("nightly",)),
            id="null-columns-fall-back-to-the-declaration",
        ),
        pytest.param(
            _stored_config(),
            None,
            (0, ()),
            id="null-columns-and-no-policy-take-enqueue-defaults",
        ),
    ],
)
def test_fire_defaults_prefer_stored_values_over_the_declaration(
    config: ActorFireConfig,
    policy: ActorFirePolicyLike | None,
    expected: tuple[int, tuple[str, ...]],
) -> None:
    """The stored row is authoritative wherever it holds a value, matching
    every other stored column the fire builder reads: a stored ``0`` priority
    or ``()`` tag tuple is an operator answer, not an absence. A NULL column
    (a row that predates the defaults sync, or a registry-less deployment)
    leaves the declaration standing, and the enqueue defaults when there is no
    declaration to fall back to."""
    assert _fire(config, policy) == expected


def test_fire_defaults_deduplicate_tags() -> None:
    assert _fire(_stored_config(tags=("billing", "billing")), _DECLARED) == (7, ("billing",))


def test_fire_defaults_reject_invalid_stored_or_declared_tags() -> None:
    with pytest.raises(ValueError, match="fire tags"):
        _fire(_stored_config(tags=("not a tag",)), _DECLARED)
    with pytest.raises(ValueError, match="fire tags"):
        _fire(_stored_config(), ActorFirePolicy(tags=("not a tag",)))


class _LegacyPolicy:
    """The policy shape existing hosts supplied before the newer fields."""

    def __init__(self, *, singleton: bool, max_pending: int | None) -> None:
        self.singleton = singleton
        self.max_pending = max_pending


def test_snapshot_actor_fire_policies_validates_and_copies_entries() -> None:
    """A supplied map becomes an immutable, independent snapshot: full
    policies round-trip, legacy two-field objects keep the enqueue defaults,
    and mutating the caller's mapping or objects later cannot reach the copy."""
    full = ActorFirePolicy(
        singleton=True,
        max_pending=4,
        priority=3,
        start_to_close=timedelta(minutes=2),
        schedule_to_close_interval=timedelta(hours=2),
        tags=("nightly", "billing"),
    )
    legacy = _LegacyPolicy(singleton=True, max_pending=6)
    supplied: dict[str, ActorFirePolicyLike] = {"full": full, "legacy": legacy}

    snapshot = snapshot_actor_fire_policies(supplied)

    assert snapshot == {
        "full": full,
        "legacy": ActorFirePolicy(singleton=True, max_pending=6),
    }
    assert snapshot["full"] is not full
    supplied["full"] = ActorFirePolicy()
    supplied.clear()
    assert snapshot["full"] == full
    assert snapshot["legacy"] == ActorFirePolicy(singleton=True, max_pending=6)


def test_snapshot_actor_fire_policies_copies_mutable_policy_attributes() -> None:
    mutable = SimpleNamespace(
        singleton=False,
        max_pending=None,
        tags=["billing"],
    )
    snapshot = snapshot_actor_fire_policies({"actor": mutable})
    mutable.singleton = True
    mutable.tags.append("nightly")
    assert snapshot["actor"] == ActorFirePolicy(tags=("billing",))


def test_snapshot_actor_fire_policies_accepts_a_zero_retry_time_budget() -> None:
    """A zero indefinite budget is valid at declaration and enqueue time, so
    its projected policy must also be valid when supplied to worker bootstrap."""
    policy = project_actor_fire_policy(
        _declare(RetryPolicy(kind="indefinite", time_budget=timedelta(0)))
    )

    snapshot = snapshot_actor_fire_policies({"declared_actor": policy})

    assert snapshot == {"declared_actor": policy}
    assert snapshot["declared_actor"].schedule_to_close_interval == timedelta(0)


@pytest.mark.parametrize(
    ("supplied", "error", "match"),
    [
        pytest.param([], TypeError, "must be a mapping", id="non-mapping"),
        pytest.param(
            {1: ActorFirePolicy()}, TypeError, "keys must be actor name", id="non-string-key"
        ),
        pytest.param({" ": ActorFirePolicy()}, ValueError, "non-empty actor name", id="blank-key"),
        pytest.param(
            {"actor": object()},
            TypeError,
            "must provide singleton, max_pending",
            id="missing-contract",
        ),
        pytest.param(
            {"actor": SimpleNamespace(singleton="yes", max_pending=None)},
            TypeError,
            "singleton must be a bool",
            id="non-bool-singleton",
        ),
        pytest.param(
            {"actor": SimpleNamespace(singleton=False, max_pending=-1)},
            ValueError,
            "max_pending must be None or a non-negative integer",
            id="negative-max-pending",
        ),
        pytest.param(
            {"actor": SimpleNamespace(singleton=False, max_pending=True)},
            ValueError,
            "max_pending must be None or a non-negative integer",
            id="bool-max-pending",
        ),
        pytest.param(
            {"actor": SimpleNamespace(singleton=False, max_pending="3")},
            ValueError,
            "max_pending must be None or a non-negative integer",
            id="string-max-pending",
        ),
        pytest.param(
            {"actor": SimpleNamespace(singleton=False, max_pending=None, priority="3")},
            TypeError,
            "priority must be an int",
            id="non-int-priority",
        ),
        pytest.param(
            {"actor": SimpleNamespace(singleton=False, max_pending=None, priority=40_000)},
            ValueError,
            "priority must fit smallint range",
            id="out-of-range-priority",
        ),
        pytest.param(
            {"actor": SimpleNamespace(singleton=False, max_pending=None, tags=("not a tag",))},
            ValueError,
            "invalid tag",
            id="invalid-tags",
        ),
        pytest.param(
            {"actor": SimpleNamespace(singleton=False, max_pending=None, start_to_close=30)},
            TypeError,
            "start_to_close must be a timedelta or None",
            id="non-timedelta-start-to-close",
        ),
        pytest.param(
            {
                "actor": SimpleNamespace(
                    singleton=False, max_pending=None, start_to_close=timedelta(0)
                )
            },
            ValueError,
            "start_to_close must be > 0",
            id="non-positive-start-to-close",
        ),
        pytest.param(
            {
                "actor": SimpleNamespace(
                    singleton=False, max_pending=None, schedule_to_close_interval=60
                )
            },
            TypeError,
            "schedule_to_close_interval must be a timedelta or None",
            id="non-timedelta-schedule-to-close-interval",
        ),
        pytest.param(
            {
                "actor": SimpleNamespace(
                    singleton=False,
                    max_pending=None,
                    schedule_to_close_interval=timedelta(seconds=-1),
                )
            },
            ValueError,
            "schedule_to_close_interval must be non-negative",
            id="negative-schedule-to-close-interval",
        ),
    ],
)
def test_snapshot_actor_fire_policies_rejects_invalid_inputs(
    supplied: object, error: type[Exception], match: str
) -> None:
    with pytest.raises(error, match=match):
        snapshot_actor_fire_policies(supplied)  # type: ignore[arg-type]  # Why: deliberate runtime-invalid inputs bypass the signature.


def test_missing_fire_policy_fields_reports_only_what_the_fire_left_defaulted() -> None:
    """The report names the declaration fields the fire actually left at an
    enqueue default: a full policy reports none whatever its values, a legacy
    object reports every field it cannot carry, and a field the stored row
    supplies is not reported because the fire stamped the stored value."""
    full = ActorFirePolicy(priority=0, tags=())
    legacy: ActorFirePolicyLike = _LegacyPolicy(singleton=True, max_pending=6)

    assert missing_fire_policy_fields(full) == ()
    assert set(missing_fire_policy_fields(legacy)) == {
        "priority",
        "tags",
        "start_to_close",
        "schedule_to_close_interval",
    }
    assert set(missing_fire_policy_fields(legacy, config=_stored_config())) == {
        "priority",
        "tags",
        "start_to_close",
        "schedule_to_close_interval",
    }
    assert set(
        missing_fire_policy_fields(legacy, config=_stored_config(priority=0, tags=("nightly",)))
    ) == {"start_to_close", "schedule_to_close_interval"}


def test_the_report_and_the_fire_agree_on_what_the_stored_row_supplies() -> None:
    """The disclosure derives from the same precedence the builder applies, so
    it can neither stay silent about a field the fire left defaulted nor
    report one the fire stamped."""
    legacy: ActorFirePolicyLike = _LegacyPolicy(singleton=False, max_pending=None)

    for config in (
        _stored_config(),
        _stored_config(priority=0),
        _stored_config(tags=()),
        _stored_config(priority=0, tags=()),
    ):
        priority, tags = _fire(config, legacy)
        reported = set(missing_fire_policy_fields(legacy, config=config))
        # Both directions: a reported field is one the fire left at the legacy
        # default, and an unreported one is a field the fire stamped from the
        # stored row.
        assert priority == (0 if "priority" in reported else config.default_priority)
        assert tags == (() if "tags" in reported else config.actor_tags)
