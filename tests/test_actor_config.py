"""Tests for the ActorConfig carrier dataclass."""

from dataclasses import FrozenInstanceError

import pytest

from taskq.actor_config import ActorConfig

# ── Construction ───────────────────────────────────────────────────────────


def test_actor_config_construction_no_metadata() -> None:
    """ActorConfig constructs with required fields and default metadata."""
    cfg = ActorConfig(actor="my_actor", max_concurrent=5, queue="default")
    assert cfg.actor == "my_actor"
    assert cfg.max_concurrent == 5
    assert cfg.queue == "default"
    assert cfg.metadata == {}


def test_actor_config_construction_with_metadata() -> None:
    """ActorConfig constructs with an explicit metadata dict."""
    meta: dict[str, object] = {"owner": "team-a", "priority": "high"}
    cfg = ActorConfig(actor="my_actor", max_concurrent=None, queue="critical", metadata=meta)
    assert cfg.actor == "my_actor"
    assert cfg.max_concurrent is None
    assert cfg.queue == "critical"
    assert cfg.metadata == {"owner": "team-a", "priority": "high"}


def test_actor_config_revalidates_retention_days_before_sync() -> None:
    with pytest.raises(ValueError, match=r"metadata\.retention_days"):
        ActorConfig(
            actor="my_actor",
            max_concurrent=5,
            queue="default",
            metadata={"retention_days": 1_000_000_000},
        )


def test_actor_config_accepts_long_zero_padded_retention_days() -> None:
    value = "0" * 5_000 + "30"
    cfg = ActorConfig(
        actor="my_actor",
        max_concurrent=5,
        queue="default",
        metadata={"retention_days": value},
    )

    assert cfg.metadata["retention_days"] == value


# ── Frozen dataclass invariant ─────────────────────────────────────────────


def test_actor_config_is_frozen() -> None:
    """Assignment to any field raises FrozenInstanceError."""
    cfg = ActorConfig(actor="my_actor", max_concurrent=5, queue="default")
    with pytest.raises(FrozenInstanceError):
        cfg.actor = "other"  # type: ignore[misc] # Why: pyright reports this as unreachable; we verify the runtime guard.


def test_actor_config_is_frozen_metadata() -> None:
    """Assignment to metadata field raises FrozenInstanceError (the dict ref itself is immutable)."""
    cfg = ActorConfig(actor="my_actor", max_concurrent=5, queue="default")
    with pytest.raises(FrozenInstanceError):
        cfg.metadata = {"new": "dict"}  # type: ignore[misc] # Why: pyright reports this as unreachable; we verify the runtime guard.


# ── Metadata-default isolation ─────────────────────────────────────────────


def test_metadata_default_fresh_per_instance() -> None:
    """Each instance gets its own empty dict - no shared-mutable-default bug."""
    a = ActorConfig(actor="a", max_concurrent=1, queue="q")
    b = ActorConfig(actor="b", max_concurrent=2, queue="q")
    a.metadata["tag"] = "x"
    assert "tag" not in b.metadata
    assert b.metadata == {}


# ── max_pending field ──────────────────────────────────────────────────────


def test_actor_config_max_pending_int_round_trips() -> None:
    """ActorConfig(max_pending=10,...) round-trips the field value."""
    cfg = ActorConfig(actor="a", max_concurrent=None, queue="q", max_pending=10)
    assert cfg.max_pending == 10


def test_actor_config_max_pending_default_is_unset() -> None:
    """ActorConfig without max_pending defaults to UNSET (distinct from explicit None)."""
    from taskq.actor_config import UNSET

    cfg = ActorConfig(actor="a", max_concurrent=None, queue="q")
    assert cfg.max_pending is UNSET


def test_actor_config_max_pending_explicit_none_round_trips() -> None:
    """ActorConfig(max_pending=None, ...) distinguishes explicit clear from UNSET."""
    cfg = ActorConfig(actor="a", max_concurrent=None, queue="q", max_pending=None)
    assert cfg.max_pending is None


# ── max_concurrent field ───────────────────────────────────────────────────


def test_actor_config_max_concurrent_is_tri_state() -> None:
    """``max_concurrent`` carries the undeclared sentinel like ``max_pending``.

    ``UNSET`` (the declaration omitted the cap) is distinct from an explicit
    ``None`` (the declaration clears it), so the startup sync can preserve an
    operator-tuned stored cap instead of overwriting it with SQL ``NULL``.
    """
    from taskq.actor_config import UNSET, Unset

    declared = ActorConfig(actor="a", max_concurrent=4, queue="q")
    assert declared.max_concurrent == 4

    omitted = ActorConfig(actor="a", max_concurrent=UNSET, queue="q")
    assert isinstance(omitted.max_concurrent, Unset)

    cleared = ActorConfig(actor="a", max_concurrent=None, queue="q")
    assert cleared.max_concurrent is None
