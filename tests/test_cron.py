"""Tests for :mod:`taskq.cron` and :mod:`taskq.scheduler`.

compute_next_fire_after with UTC.
compute_next_fire_after at minute boundary.
_resolve_factory succeeds and caches.
_resolve_factory failure - ModuleNotFoundError.
_resolve_factory failure - AttributeError.
cron() with both payload_factory and static_payload raises ValueError.
cron() with an ActorRef validates and stores its payload model in JSON mode,
       rejects non-importable payload factories, and never runs a model
       validator for a payload-less declaration.
cron payload-factory executor: cancelled queued calls are skipped, admission
       is bounded and non-blocking, failed worker startup never runs a refused
       call, a retired generation exits its workers and refuses new calls, a
       factory's SystemExit spares its worker, residue
       stops at the process ceiling, and a real subprocess proves a hung
       factory cannot hang interpreter exit.
property test - compute_next_fire_after always returns a datetime
       strictly after the `after` argument for valid expressions.
"""

import asyncio
import contextlib
import gc
import importlib
import inspect
import os
import subprocess
import sys
import textwrap
import threading
import weakref
from collections.abc import Awaitable, Callable, Coroutine, Iterator
from dataclasses import FrozenInstanceError
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from pathlib import Path
from typing import Any, Self, cast
from uuid import UUID
from zoneinfo import ZoneInfo

import pytest
from croniter import croniter
from hypothesis import assume, given, settings
from hypothesis import strategies as st
from pydantic import BaseModel, ValidationError, model_validator

import taskq
from taskq import PayloadValidationError, actor
from taskq.backend._protocol import ScheduleRecord
from taskq.cron import (
    _FACTORY_POOL_RESIDUE_LIMIT,
    _FACTORY_POOL_SIZE,
    DST_STRATEGIES,
    CronScheduleSpec,
    ScheduleHandle,
    _check_gap,
    _DaemonFactoryExecutor,
    _factory_cache,
    _fold_to_utc,
    _is_ambiguous_time,
    _resolve_factory,
    compute_next_fire_after,
    cron,
    resolve_payload,
)
from taskq.exceptions import SystemExitCarrierError
from taskq.scheduler import _CRON_REGISTRY, get_registered_crons, register_cron
from taskq.testing.assertions import wait_for_condition


def test_dst_strategies_matches_the_literal() -> None:
    """One source of truth for the DST strategy set.

    The set was hand-rolled three times (backend validation, cron loop
    coercion, admin ops coercion) before this export; a fourth hand-rolled
    copy would drift against the ``DstStrategy`` Literal the type checker
    enforces. Derived via ``get_args`` so adding a strategy to the Literal
    updates the set - and every coercion site - with it.
    """
    assert frozenset({"skip", "firstof", "allof"}) == DST_STRATEGIES


def _sample_factory() -> dict[str, int]:
    return {"x": 1}


class _SamplePayload(BaseModel):
    name: str
    count: int


def _sample_model_factory() -> _SamplePayload:
    return _SamplePayload(name="test", count=3)


async def _async_factory() -> "dict[str, str]":
    return {"async": "yes"}


def _bad_factory() -> int:
    return 42


# ── Autouse fixture: restore _CRON_REGISTRY and _factory_cache ──────


@pytest.fixture(autouse=True)
def _restore_module_globals(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:  # pyright: ignore[reportUnusedFunction] # Why: pytest autouse fixture consumed implicitly by the test runner; pyright does not track fixture usage.
    """Snapshot and restore _CRON_REGISTRY and _factory_cache.

    Tests that use ``register_cron`` or ``_resolve_factory`` mutate
    module-level state; this fixture ensures every test starts clean.
    File-scope autouse is justified because the majority of tests in
    this file touch the registry or cache.
    """
    original_registry = list(_CRON_REGISTRY)
    original_cache = dict(_factory_cache)
    try:
        yield
    finally:
        _CRON_REGISTRY.clear()
        _CRON_REGISTRY.extend(original_registry)
        _factory_cache.clear()
        _factory_cache.update(original_cache)


# ── compute_next_fire_after with UTC ────────────────────────


def testcompute_next_fire_after_utc() -> None:
    """'0 3 * * *' at 10:00 UTC → next 03:00 UTC."""
    after = datetime(2025, 1, 1, 10, 0, 0, tzinfo=UTC)
    result = compute_next_fire_after("0 3 * * *", "UTC", after)
    assert result == [datetime(2025, 1, 2, 3, 0, 0, tzinfo=UTC)]


# ── compute_next_fire_after at minute boundary ───────────────


def testcompute_next_fire_after_minute_boundary() -> None:
    """'*/5 * * * *' at 10:00 UTC → 10:05 UTC."""
    after = datetime(2025, 1, 1, 10, 0, 0, tzinfo=UTC)
    result = compute_next_fire_after("*/5 * * * *", "UTC", after)
    assert result == [datetime(2025, 1, 1, 10, 5, 0, tzinfo=UTC)]


# ── compute_next_fire_after with a 6-field (seconds) expression ──────


def testcompute_next_fire_after_seconds_precision() -> None:
    """'*/5 * * * * *' (6-field, seconds precision) at 10:00:00 UTC → 10:00:01 UTC."""
    after = datetime(2025, 1, 1, 10, 0, 0, tzinfo=UTC)
    result = compute_next_fire_after("*/5 * * * * *", "UTC", after)
    assert result == [datetime(2025, 1, 1, 10, 0, 1, tzinfo=ZoneInfo("UTC"))]


# ── compute_next_fire_after: candidate.tzinfo is None branch ─────────


def testcompute_next_fire_after_naive_candidate_gets_localized(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When croniter.get_next returns a naive datetime, compute_next_fire_after
    localizes it to the schedule's timezone (line: `if candidate.tzinfo is None`).

    Real croniter versions always return a tz-aware candidate when given a
    tz-aware `after_local`; this test forces the naive branch by monkeypatching
    croniter.get_next, since it is otherwise unreachable through real croniter
    behavior with the installed version.
    """

    def fake_get_next(
        self: croniter, ret_type: object = None, *args: object, **kwargs: object
    ) -> datetime:
        return datetime(2025, 6, 15, 10, 30, 0)  # noqa: DTZ001  # Why: the naive candidate is the input the localization branch handles.

    monkeypatch.setattr(croniter, "get_next", fake_get_next)
    after = datetime(2025, 6, 15, 8, 0, 0, tzinfo=UTC)
    result = compute_next_fire_after(
        "30 10 * * *", "America/New_York", after, dst_strategy="firstof"
    )
    tz = ZoneInfo("America/New_York")
    assert result == [datetime(2025, 6, 15, 10, 30, 0, tzinfo=tz)]


# ── compute_next_fire_after: dst gap (spring-forward) ────────────────


def testcompute_next_fire_after_gap_day_fires_at_gap_end_not_next_day() -> None:
    """Unforced vectors for the REAL gap behavior on spring-forward day.

    On 2025-03-30 Europe/Berlin the local wall 02:00→03:00 never exists
    (the gap is [02:00, 03:00)).  croniter's aware-seed resolution, the
    only path production seeds reach, answers a match that falls inside
    the gap with the gap's END instant - the fire still happens that day,
    delayed by the gap's length.  It does not skip to the next day's
    match, and it does not drop the first valid post-gap match:

    * a daily 02:30 fires that day at 03:00 (a shifted instant, not a
      cron match - 'next valid cron match' would be 2025-03-31 02:30);
    * an hourly schedule's 02:00 match shifts to 03:00 and the 03:00
      match is that same instant, so nothing between the seed and the
      answer is dropped;
    * a minutely schedule's 60 gap minutes collapse to the single 03:00
      fire (the first post-gap match, at its normal wall time).

    The monkeypatched tests below pin the defensive branch that governs
    if a future croniter ever returns a nonexistent candidate; these pin
    what operators actually observe today.  All three strategies share
    the gap behavior, and 'allof' returns one element on a gap day (a
    gap has no fold pair to double).
    """
    tz_name = "Europe/Berlin"
    tz = ZoneInfo(tz_name)
    gap_end = datetime(2025, 3, 30, 3, 0, tzinfo=tz)

    seed = datetime(2025, 3, 30, 1, 30, tzinfo=tz)  # 01:30 cet, exists
    out = compute_next_fire_after("30 2 * * *", tz_name, seed, dst_strategy="skip")
    assert out == [gap_end], (
        "the transition-day fire must happen at the gap's end, not skip to "
        f"the next day's match, got {[d.isoformat() for d in out]}"
    )

    out = compute_next_fire_after("0 * * * *", tz_name, seed, dst_strategy="skip")
    assert out == [gap_end], (
        "the hourly 02:00 match shifts to the gap end and IS the 03:00 "
        f"match; nothing in between may be dropped, got {[d.isoformat() for d in out]}"
    )

    seed = datetime(2025, 3, 30, 1, 59, tzinfo=tz)
    out = compute_next_fire_after("* * * * *", tz_name, seed, dst_strategy="skip")
    assert out == [gap_end], (
        "the gap's minutes are skipped and the first post-gap match fires "
        f"at its normal wall time, got {[d.isoformat() for d in out]}"
    )

    for strategy in ("firstof", "allof"):
        seed = datetime(2025, 3, 30, 1, 30, tzinfo=tz)
        out = compute_next_fire_after("30 2 * * *", tz_name, seed, dst_strategy=strategy)
        assert out == [gap_end], (
            f"{strategy} shares the gap behavior and answers one instant on "
            f"a gap day, got {[d.isoformat() for d in out]}"
        )


def testcompute_next_fire_after_gap_advances_to_next_valid_match(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On 2025-03-09 America/New_York, 02:00→03:00 (02:30 does not exist).
    Forcing croniter to return the nonexistent 02:30 candidate exercises
    the gap-detection and _check_gap advancement; the result is the next
    valid cron match (2025-03-10 02:30), not the same-day gap time.

    Real croniter already resolves this internally for the installed
    version (it never returns 02:30 for '30 2 * * *' on this date), so the
    gap branch is forced via monkeypatching the first get_next call only;
    the second internal call (cr2.get_next inside compute_next_fire_after)
    falls through to the real implementation.
    """
    tz = ZoneInfo("America/New_York")
    calls = {"n": 0}
    original_get_next = cast(Any, croniter.get_next)

    def fake_get_next(
        self: croniter, ret_type: object = None, *args: object, **kwargs: object
    ) -> datetime:
        calls["n"] += 1
        if calls["n"] == 1:
            return datetime(2025, 3, 9, 2, 30, 0, tzinfo=tz)
        return cast(datetime, original_get_next(self, ret_type, *args, **kwargs))

    monkeypatch.setattr(croniter, "get_next", fake_get_next)
    after = datetime(2025, 3, 8, 20, 0, 0, tzinfo=UTC)
    result = compute_next_fire_after("30 2 * * *", "America/New_York", after, dst_strategy="skip")
    assert result == [datetime(2025, 3, 10, 2, 30, 0, tzinfo=tz)]


def testcompute_next_fire_after_gap_naive_next_valid_gets_localized(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When the second (post-gap) croniter.get_next call also returns a naive
    datetime, compute_next_fire_after localizes it too before delegating to
    _check_gap (line: `if next_valid.tzinfo is None`)."""
    tz = ZoneInfo("America/New_York")
    calls = {"n": 0}

    def fake_get_next(
        self: croniter, ret_type: object = None, *args: object, **kwargs: object
    ) -> datetime:
        calls["n"] += 1
        if calls["n"] == 1:
            return datetime(2025, 3, 9, 2, 30, 0)  # noqa: DTZ001  # Why: a naive wall-clock candidate is what the gap-day localization handles.
        if calls["n"] == 2:
            return datetime(2025, 3, 10, 2, 30, 0)  # noqa: DTZ001  # Why: same naive candidate shape on the second, post-gap call.
        raise AssertionError("unexpected third croniter.get_next call")

    monkeypatch.setattr(croniter, "get_next", fake_get_next)
    after = datetime(2025, 3, 8, 20, 0, 0, tzinfo=UTC)
    result = compute_next_fire_after("30 2 * * *", "America/New_York", after, dst_strategy="skip")
    assert result == [datetime(2025, 3, 10, 2, 30, 0, tzinfo=tz)]


# ── compute_next_fire_after: dst overlap (fall-back) ──────────────────


def testcompute_next_fire_after_overlap_allof_returns_both_occurrences() -> None:
    """On 2025-11-02 America/New_York, 02:00→01:00 (01:30 occurs twice).
    dst_strategy='allof' returns both UTC instants, 1 hour apart."""
    tz = ZoneInfo("America/New_York")
    after = datetime(2025, 11, 1, 20, 0, 0, tzinfo=tz).astimezone(UTC)
    result = compute_next_fire_after("30 1 * * *", "America/New_York", after, dst_strategy="allof")
    assert len(result) == 2
    assert result[0].astimezone(UTC) == datetime(2025, 11, 2, 5, 30, 0, tzinfo=UTC)
    assert result[1].astimezone(UTC) == datetime(2025, 11, 2, 6, 30, 0, tzinfo=UTC)


@pytest.mark.parametrize("dst_strategy", ["skip", "firstof"])
def testcompute_next_fire_after_overlap_skip_and_firstof_use_earlier_occurrence(
    dst_strategy: str,
) -> None:
    """For the same DST overlap, 'skip' and 'firstof' both return only the
    earlier (fold=0) occurrence."""
    tz = ZoneInfo("America/New_York")
    after = datetime(2025, 11, 1, 20, 0, 0, tzinfo=tz).astimezone(UTC)
    result = compute_next_fire_after(
        "30 1 * * *",
        "America/New_York",
        after,
        dst_strategy=cast(Any, dst_strategy),
    )
    assert len(result) == 1
    assert result[0].astimezone(UTC) == datetime(2025, 11, 2, 5, 30, 0, tzinfo=UTC)


def testcompute_next_fire_after_overlap_seed_on_spent_earlier_occurrence_advances_beyond_range() -> (
    None
):
    """A fold-0 seed SITTING ON the overlap's earlier occurrence - the slot
    that just fired - must be answered with a fire strictly after the seed
    under ``skip`` and ``firstof``.

    WHY IT MATTERS: the seed (``server_now`` in the tick, ``next_fire_at``'s
    re-anchor) at wall 01:30 fold=0 IS the earlier occurrence, already
    spent. croniter answers the fold-1 replay (strictly after, correct for
    its own wall semantics); the overlap branch then re-interpreted that
    candidate at fold=0 for ``skip``/``firstof`` - the same instant as the
    seed. The tick's advance wrote a ``next_fire_at`` at or before the
    instant that had just fired: the schedule stayed due, and re-fired
    every tick through the rest of the repeated hour. The function's own
    contract says it may never answer at or before its seed; for a spent
    slot the replay is owed nothing, the next fire is the first match
    beyond the repeated range - the same answer a fold-1 seed inside the
    range already gets.
    """
    tz = ZoneInfo("America/New_York")
    # 2025-11-02 01:30 fold=0 edt == 05:30 UTC: the earlier occurrence of
    # the day's only 01:30 slot, the instant a tick at that slot fires.
    spent = datetime(2025, 11, 2, 1, 30, 0, tzinfo=tz)
    assert spent.astimezone(UTC) == datetime(2025, 11, 2, 5, 30, 0, tzinfo=UTC)
    assert spent.fold == 0
    for dst_strategy in ("skip", "firstof"):
        result = compute_next_fire_after(
            "30 1 * * *",
            "America/New_York",
            spent,
            dst_strategy=cast(Any, dst_strategy),
        )
        assert len(result) == 1
        assert result[0].astimezone(UTC) > spent.astimezone(UTC), (
            f"{dst_strategy}: a seed on the spent earlier occurrence must "
            "be answered strictly after itself"
        )
        # The first match beyond the repeated range: the next day's 01:30
        # (unambiguous, est), not the fold-1 replay of today's slot.
        assert result[0].astimezone(UTC) == datetime(2025, 11, 3, 6, 30, 0, tzinfo=UTC)


def testcompute_next_fire_after_overlap_seed_just_before_slot_still_fires_the_slot() -> None:
    """The spent-slot advance must not swallow the slot itself: a seed just
    before the overlap slot still answers that slot's earlier occurrence."""
    tz = ZoneInfo("America/New_York")
    before = datetime(2025, 11, 2, 1, 29, 0, tzinfo=tz)
    result = compute_next_fire_after("30 1 * * *", "America/New_York", before, dst_strategy="skip")
    assert len(result) == 1
    assert result[0].astimezone(UTC) == datetime(2025, 11, 2, 5, 30, 0, tzinfo=UTC)


def testcompute_next_fire_after_overlap_seed_on_spent_slot_allof_answers_the_replay() -> None:
    """Under ``allof`` the same spent fold-0 seed answers the fold-1
    replay: both occurrences fire, the fold-0 one just did."""
    tz = ZoneInfo("America/New_York")
    spent = datetime(2025, 11, 2, 1, 30, 0, tzinfo=tz)
    result = compute_next_fire_after("30 1 * * *", "America/New_York", spent, dst_strategy="allof")
    assert len(result) == 1
    assert result[0].astimezone(UTC) == datetime(2025, 11, 2, 6, 30, 0, tzinfo=UTC)


def testcompute_next_fire_after_chain_never_stalls_in_a_repeated_range() -> None:
    """Chained fires across a fall-back day strictly increase in absolute
    time for every strategy: the walk has no zero-interval fixed point.

    Seeds cover every minute of the repeated hour (fold 0 and fold 1),
    the zone where the fixed point lived. This is the property the tick
    depends on: ``next_fire_at`` advancing past the instant it was seeded
    from is what makes a due schedule eventually not-due.
    """
    tz_name = "America/New_York"
    tz = ZoneInfo(tz_name)
    for dst_strategy in ("skip", "firstof", "allof"):
        for minute in (0, 30, 45, 59):
            for fold in (0, 1):
                seed = datetime(2025, 11, 2, 1, minute, tzinfo=tz).replace(fold=fold)
                cursor = seed
                for _ in range(6):
                    fires = compute_next_fire_after(
                        "30 1 * * *",
                        tz_name,
                        cursor,
                        dst_strategy=cast(Any, dst_strategy),
                    )
                    assert all(f.astimezone(UTC) > cursor.astimezone(UTC) for f in fires), (
                        f"{dst_strategy} fold={fold} minute={minute}: chain broke at "
                        f"{cursor} -> {fires}"
                    )
                    cursor = fires[-1]


# ── _is_ambiguous_time converts when tzinfo is not the target tz object ──


def test_is_ambiguous_time_converts_dt_with_different_tzinfo() -> None:
    """_is_ambiguous_time converts *dt* to *tz* first when dt.tzinfo is not
    the same object as *tz* (exercises the `dt = dt.astimezone(tz)` branch)."""
    tz = ZoneInfo("America/New_York")
    ambiguous_instant = datetime(2025, 11, 2, 5, 30, 0, tzinfo=UTC)
    assert _is_ambiguous_time(ambiguous_instant, tz) is True

    unambiguous_instant = datetime(2025, 6, 15, 14, 30, 0, tzinfo=UTC)
    assert _is_ambiguous_time(unambiguous_instant, tz) is False


# ── _fold_to_utc resolves ambiguous local time by fold value ──────────


def test_fold_to_utc_resolves_by_fold_value() -> None:
    """_fold_to_utc(dt, tz, fold=0) and fold=1 resolve to UTC instants
    1 hour apart for an ambiguous local time."""
    tz = ZoneInfo("America/New_York")
    ambiguous_local = datetime(2025, 11, 2, 1, 30, 0, tzinfo=tz)
    earlier = _fold_to_utc(ambiguous_local, tz, fold=0)
    later = _fold_to_utc(ambiguous_local, tz, fold=1)
    assert earlier.astimezone(UTC) == datetime(2025, 11, 2, 5, 30, 0, tzinfo=UTC)
    assert later.astimezone(UTC) == datetime(2025, 11, 2, 6, 30, 0, tzinfo=UTC)


# ── _check_gap advances past a dst gap, localizes naive input ─────────


def test_check_gap_advances_naive_gap_datetime_to_valid_time() -> None:
    """_check_gap localizes a naive datetime and advances minute-by-minute
    out of a DST gap until the wall-clock time round-trips through UTC."""
    tz = ZoneInfo("America/New_York")
    gap_dt = datetime(2025, 3, 9, 2, 15, 0)  # noqa: DTZ001  # Why: a naive gap position is the input _check_gap must localize.
    result = _check_gap(gap_dt, tz)
    assert result == datetime(2025, 3, 9, 3, 0, 0, tzinfo=tz)


def test_check_gap_returns_unchanged_when_already_valid() -> None:
    """_check_gap returns *dt* unchanged when it is not in a DST gap."""
    tz = ZoneInfo("America/New_York")
    valid_dt = datetime(2025, 6, 15, 10, 0, 0)  # noqa: DTZ001  # Why: a naive non-gap position is the input _check_gap must localize unchanged.
    result = _check_gap(valid_dt, tz)
    assert result == datetime(2025, 6, 15, 10, 0, 0, tzinfo=tz)


# ── cron() with valid expression returns CronScheduleSpec ────────────


def test_cron_valid_expression() -> None:
    """cron() with valid expression returns CronScheduleSpec with correct fields."""
    spec = cron("*/5 * * * *", "my_actor", timezone="UTC", enabled=True)
    assert isinstance(spec, CronScheduleSpec)
    assert spec.actor == "my_actor"
    assert spec.cron_expr == "*/5 * * * *"
    assert spec.timezone == "UTC"
    assert spec.enabled is True
    assert spec.payload_factory is None
    assert spec.static_payload is None
    assert spec.name == ""


# ── CronScheduleSpec name defaults to "" and identity_key to None ────


def test_cron_schedule_spec_name_defaults_empty_string() -> None:
    """CronScheduleSpec.name defaults to '' so existing (actor-only)
    schedules map to the (actor, '') uniqueness key after migration."""
    spec = CronScheduleSpec(actor="a", cron_expr="0 * * * *")
    assert spec.name == ""


def test_cron_schedule_spec_identity_key_defaults_none() -> None:
    """CronScheduleSpec.identity_key defaults to None."""
    spec = CronScheduleSpec(actor="a", cron_expr="0 * * * *")
    assert spec.identity_key is None


def test_cron_accepts_name_and_identity_key() -> None:
    """cron() accepts name and identity_key and forwards them to CronScheduleSpec."""
    from taskq.backend._protocol import IdentityKey

    spec = cron(
        "0 * * * *",
        "per_property_actor",
        name="prop-123",
        identity_key=IdentityKey("sync:entity:123"),
    )
    assert spec.name == "prop-123"
    assert spec.identity_key is not None
    assert str(spec.identity_key) == "sync:entity:123"


# ── cron() with invalid expression raises ValueError ─────────────────


def test_cron_invalid_expression() -> None:
    """cron() with invalid expression raises ValueError."""
    with pytest.raises(ValueError, match="Invalid cron expression"):
        cron("not valid", "my_actor")


# ── cron() with both payload_factory and static_payload raises ValueError ──


def test_cron_mutually_exclusive_fields() -> None:
    """cron() with both payload_factory and static_payload raises ValueError."""
    with pytest.raises(ValueError, match="mutually exclusive"):
        cron(
            "*/5 * * * *",
            "my_actor",
            payload_factory="some.module.fn",
            static_payload={"key": "value"},
        )


# ── cron() auto-registers via register_cron ─────────────────────────


def test_cron_auto_registers() -> None:
    """cron() automatically calls register_cron."""
    spec = cron("0 * * * *", "auto_actor")
    registered = get_registered_crons()
    assert spec in registered


# ── Typed actor refs and payload declarations ──────────────────────────


class _Tone(StrEnum):
    WARM = "warm"


class _InvoicePayload(BaseModel):
    amount: Decimal
    tone: _Tone


class _OtherPayload(BaseModel):
    other: str = ""


@actor(name="_cron_invoice_actor")
async def _cron_invoice_actor(payload: _InvoicePayload) -> None:
    pass


class _NeverValidatedPayload(BaseModel):
    value: int = 0

    @model_validator(mode="after")
    def _refuse_validation(self) -> Self:
        raise ValueError("a payload model must not be validated when no payload is declared")


@actor(name="_cron_never_validated_actor")
async def _cron_never_validated_actor(payload: _NeverValidatedPayload) -> None:
    pass


def _invoice_factory() -> _InvoicePayload:
    return _InvoicePayload(amount=Decimal("2"), tone=_Tone.WARM)


async def _async_invoice_factory() -> _InvoicePayload:
    return _InvoicePayload(amount=Decimal("3"), tone=_Tone.WARM)


class _AwaitableInvoicePayload:
    def __await__(self) -> Iterator[Any]:
        async def build() -> _InvoicePayload:
            return _InvoicePayload(amount=Decimal("4"), tone=_Tone.WARM)

        return build().__await__()


def _awaitable_invoice_factory() -> Awaitable[_InvoicePayload]:
    return _AwaitableInvoicePayload()


def _exploding_invoice_factory() -> _InvoicePayload:
    raise AssertionError("a payload factory must not be called at declaration time")


def _make_closure_factory() -> object:
    def _nested_factory() -> _InvoicePayload:
        return _InvoicePayload(amount=Decimal("4"), tone=_Tone.WARM)

    return _nested_factory


class _FactoryOwner:
    def build(self) -> _InvoicePayload:
        return _InvoicePayload(amount=Decimal("5"), tone=_Tone.WARM)


class _CallableFactory:
    def __call__(self) -> _InvoicePayload:
        return _InvoicePayload(amount=Decimal("6"), tone=_Tone.WARM)


#: Non-importable factories a declaration must refuse: the worker imports the
#: stored dotted path, and none of these is reachable by name.
_NON_IMPORTABLE_FACTORIES = (
    (lambda: _InvoicePayload(amount=Decimal("7"), tone=_Tone.WARM), "lambda"),
    (_make_closure_factory(), "module-level function"),
    (_FactoryOwner().build, "bound method"),
    (_CallableFactory(), "callable instances"),
)


def test_cron_with_actor_ref_stores_model_payload_in_json_mode() -> None:
    """A typed ref binds the payload model, stored JSON-safe like enqueue stores it."""
    spec = cron(
        "0 * * * *",
        _cron_invoice_actor,
        static_payload=_InvoicePayload(amount=Decimal("1.50"), tone=_Tone.WARM),
    )

    assert spec.actor == "_cron_invoice_actor"
    assert spec.static_payload == {"amount": "1.50", "tone": "warm"}


def test_cron_with_string_actor_stores_a_model_payload_in_json_mode() -> None:
    """The legacy string actor keeps working and still gets JSON-safe serialization."""
    spec = cron(
        "0 * * * *",
        "_cron_invoice_actor",
        static_payload=_InvoicePayload(amount=Decimal("1.50"), tone=_Tone.WARM),
    )

    assert spec.actor == "_cron_invoice_actor"
    assert spec.static_payload == {"amount": "1.50", "tone": "warm"}


def test_cron_with_actor_ref_rejects_another_actors_payload_model() -> None:
    """A mismatched payload model fails at declaration time, before registration."""
    with pytest.raises(PayloadValidationError, match="_cron_invoice_actor"):
        cron(
            "0 * * * *",
            _cron_invoice_actor,
            static_payload=_OtherPayload(),  # pyright: ignore[reportCallIssue]  # Why: the test's point is the static mismatch the overload rejects and the runtime validation catches.
        )

    assert "_cron_invoice_actor" not in [spec.actor for spec in get_registered_crons()]


def test_cron_with_actor_ref_rejects_an_invalid_field_dict() -> None:
    """A dict missing a required model field fails with the field path, not a silent store."""
    with pytest.raises(PayloadValidationError) as excinfo:
        cron(
            "0 * * * *",
            _cron_invoice_actor,
            static_payload={"tone": "warm"},  # pyright: ignore[reportCallIssue]  # Why: a typed ref rejects a raw dict statically; the test pins the runtime validation behind that door.
        )

    assert excinfo.value.actor == "_cron_invoice_actor"
    assert [error["loc"] for error in excinfo.value.validation_errors] == [("amount",)]


def test_cron_with_actor_ref_and_no_payload_never_validates_the_model() -> None:
    """A payload-less declaration must not run the actor's model validators."""
    spec = cron("0 * * * *", _cron_never_validated_actor)

    assert spec.actor == "_cron_never_validated_actor"
    assert spec.static_payload is None


@pytest.mark.parametrize(
    "factory",
    [
        _invoice_factory,
        _async_invoice_factory,
        _exploding_invoice_factory,
    ],
    ids=["sync", "async", "never-called"],
)
def test_cron_stores_a_module_level_factory_as_its_dotted_path(
    factory: Any,
) -> None:
    """A callable factory becomes the importable path, and the callable is never invoked."""
    spec = cron("0 * * * *", _cron_invoice_actor, payload_factory=factory)

    assert spec.payload_factory == f"{__name__}.{factory.__qualname__}"
    assert spec.static_payload is None


@pytest.mark.parametrize(
    ("factory", "diagnosis"),
    _NON_IMPORTABLE_FACTORIES,
    ids=["lambda", "closure", "bound-method", "callable-instance"],
)
def test_cron_rejects_a_payload_factory_it_cannot_import(factory: Any, diagnosis: str) -> None:
    """Only a module-level function can be stored as a path the worker imports."""
    with pytest.raises(ValueError, match=diagnosis):
        cron("0 * * * *", _cron_invoice_actor, payload_factory=factory)


def test_cron_rejects_a_factory_replaced_on_its_module(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The stored path must resolve back to the same function, not another module attribute."""
    original_factory = _invoice_factory
    monkeypatch.setattr(f"{__name__}._invoice_factory", _async_invoice_factory)

    with pytest.raises(ValueError, match="under that name"):
        cron("0 * * * *", _cron_invoice_actor, payload_factory=original_factory)


@pytest.mark.asyncio
async def test_resolve_payload_serializes_model_results_in_json_mode() -> None:
    """A factory's model result reaches the job payload exactly as enqueue stores it.

    JSON mode is the contract for values a plain ``model_dump`` leaves as
    Python objects: a Decimal would otherwise reach the jsonb write as a
    non-JSON value and an enum as its member.
    """
    sync_result = await resolve_payload(f"{__name__}._invoice_factory", {})
    async_result = await resolve_payload(f"{__name__}._async_invoice_factory", {})

    assert sync_result == {"amount": "2", "tone": "warm"}
    assert async_result == {"amount": "3", "tone": "warm"}


@pytest.mark.asyncio
async def test_resolve_payload_awaits_a_factory_returned_awaitable() -> None:
    """The published Awaitable factory contract includes more than coroutine objects."""
    result = await resolve_payload(f"{__name__}._awaitable_invoice_factory", {})

    assert result == {"amount": "4", "tone": "warm"}


# ── one budget for a coroutine-returning sync factory ─────────────────
#
# A sync factory that RETURNS a coroutine spends the budget twice if each
# phase gets its own ``wait_for``: the call on the worker thread, then the
# await of what it returned.  The published contract is one ``timeout_s``
# for the factory, so the tick's whole-tick clamp holds as promised and a
# factory that hangs in either phase is cut (and struck) inside its grant
# instead of past the leader's ``asyncio.timeout_at``.


class _SteppableClock:
    """A loop-clock double patched over ``cron._loop_clock``.

    Only the factory's REMAINING-budget arithmetic reads this clock; the
    ``asyncio.wait_for`` deadline it computes is still real, short and
    bounded by the budget under test.
    """

    def __init__(self, t0: float) -> None:
        self._now = t0

    def __call__(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += seconds


class _TwoPhaseFactoryState:
    """State shared between a two-phase budget test and its dotted-path factory.

    The factory is reachable only through the schedule's stored
    ``payload_factory`` path, so the call-phase spend it simulates and the
    coroutine it hands back are published here: the test drives the first and
    asserts on the second when the resolve returns.
    """

    def __init__(self) -> None:
        self.clock = _SteppableClock(0.0)
        self.call_phase_spend = 0.0
        self.awaitable: Coroutine[Any, Any, object] | None = None
        # Why Future[Any]: the tests publish running Tasks here, and Future's
        # type parameter is invariant, so Future[object] would refuse them.
        self.task: asyncio.Future[Any] | None = None
        self.second_phase_ran = False


_two_phase_state = _TwoPhaseFactoryState()

#: Held by the slow-call factory below until the test has let the deadline cut
#: its waiter: an event, so the ordering is the test's, not the clock's.
_two_phase_call_release = threading.Event()
_two_phase_call_started = threading.Event()


async def _two_phase_second_phase(delay_s: float) -> _InvoicePayload:
    """The coroutine a two-phase factory returns: loop-affine work the
    remaining budget must still be able to cut."""
    await asyncio.sleep(delay_s)
    _two_phase_state.second_phase_ran = True
    return _InvoicePayload(amount=Decimal("9"), tone=_Tone.WARM)


def _two_phase_invoice_factory() -> Awaitable[_InvoicePayload]:  # pyright: ignore[reportUnusedFunction]  # Why: resolved at runtime via its dotted path (payload_factory), never imported; pyright cannot see the string reference.
    """Sync factory that spends ``call_phase_spend`` and returns a coroutine."""
    _two_phase_state.clock.advance(_two_phase_state.call_phase_spend)
    coroutine = _two_phase_second_phase(0.5)
    _two_phase_state.awaitable = coroutine
    return coroutine


def _two_phase_slow_call_factory() -> Awaitable[_InvoicePayload]:  # pyright: ignore[reportUnusedFunction]  # Why: resolved at runtime via its dotted path (payload_factory), never imported; pyright cannot see the string reference.
    """Sync factory whose CALL phase outlives the budget it then returns an
    awaitable for: the waiter is gone before the awaitable exists.

    Blocked on the test's release event rather than a sleep, so the call cannot
    finish before the deadline has cut its waiter.  The wait is bounded so a
    failing test cannot park this pool thread for the process's life.
    """
    _two_phase_call_started.set()
    _two_phase_call_release.wait(timeout=10.0)
    coroutine = _two_phase_second_phase(0.5)
    _two_phase_state.awaitable = coroutine
    return coroutine


def _two_phase_task_factory() -> asyncio.Future[object]:  # pyright: ignore[reportUnusedFunction]  # Why: resolved at runtime via its dotted path (payload_factory), never imported; pyright cannot see the string reference.
    """Sync factory that spends ``call_phase_spend`` and returns a running Task.

    The Task is loop work that already exists when the resolve reads it, so an
    exhausted budget cannot merely decline to await it: whatever cuts the wait
    owns the duty to stop the body the factory set running.
    """
    _two_phase_state.clock.advance(_two_phase_state.call_phase_spend)
    task = _two_phase_state.task
    assert task is not None, "the test must publish the Task before the resolve"
    return task


def _two_phase_slow_call_task_factory() -> asyncio.Future[object]:  # pyright: ignore[reportUnusedFunction]  # Why: resolved at runtime via its dotted path (payload_factory), never imported; pyright cannot see the string reference.
    """Sync factory whose CALL phase outlives its waiter and then returns a Task.

    Blocked on the test's release event rather than a sleep, so the waiter is
    gone before the Task arrives: the reclaim that runs on the worker thread
    must stop it through the Task's own loop.  The wait is bounded so a failing
    test cannot park this pool thread for the process's life.
    """
    _two_phase_call_started.set()
    _two_phase_call_release.wait(timeout=10.0)
    task = _two_phase_state.task
    assert task is not None, "the test must publish the Task before the resolve"
    return task


def _arm_two_phase_factory(monkeypatch: pytest.MonkeyPatch, *, spend_s: float) -> None:
    """Point the factories at a fresh steppable clock and reset their state."""
    clock = _SteppableClock(100.0)
    # Why the importlib lookup: ``taskq`` re-exports the ``cron`` decorator under
    # the submodule's own name, so ``import taskq.cron as ...`` binds the function.
    cron_module = importlib.import_module("taskq.cron")
    monkeypatch.setattr(cron_module, "_loop_clock", clock)
    _two_phase_state.clock = clock
    _two_phase_state.call_phase_spend = spend_s
    _two_phase_state.awaitable = None
    _two_phase_state.task = None
    _two_phase_state.second_phase_ran = False
    _two_phase_call_release.clear()
    _two_phase_call_started.clear()


@pytest.mark.asyncio
async def test_a_coroutine_returning_factory_spends_one_budget_across_both_phases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The await phase gets the REMAINDER of the budget, not a second one.

    The call phase spends 0.8s of a 1.0s budget, so the returned coroutine has
    ~0.2s left: work that needs 0.5s must be cut as a ``TimeoutError`` naming
    the factory.  A fresh budget for the second phase would let that same work
    finish and hand back a payload, letting the two phases exceed the single
    1.0s grant.
    """
    _arm_two_phase_factory(monkeypatch, spend_s=0.8)

    with pytest.raises(TimeoutError, match="timed out after 1s") as exc_info:
        await resolve_payload(f"{__name__}._two_phase_invoice_factory", {}, timeout_s=1.0)

    assert f"{__name__}._two_phase_invoice_factory" in str(exc_info.value), (
        "the failure must name the factory whose phases outran the budget"
    )
    assert not _two_phase_state.second_phase_ran, (
        "the returned coroutine completed: it was awaited past the budget's end"
    )


@pytest.mark.asyncio
async def test_an_exhausted_budget_closes_the_returned_coroutine_without_awaiting_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A budget spent in the call phase closes the coroutine it returns.

    Nothing may be awaited once the only budget is gone, and a coroutine left
    unawaited is a ``RuntimeWarning`` against a factory that did exactly what
    its contract allows.  The resolve therefore fails with the named
    ``TimeoutError`` and the coroutine is closed, never started.
    """
    _arm_two_phase_factory(monkeypatch, spend_s=1.5)

    with pytest.raises(TimeoutError, match="timed out after 1s") as exc_info:
        await resolve_payload(f"{__name__}._two_phase_invoice_factory", {}, timeout_s=1.0)

    assert f"{__name__}._two_phase_invoice_factory" in str(exc_info.value)
    awaitable = _two_phase_state.awaitable
    assert awaitable is not None, "the factory never ran, so the test proves nothing"
    assert inspect.getcoroutinestate(awaitable) == inspect.CORO_CLOSED, (
        "the coroutine the factory returned was left unawaited and unclosed: "
        "Python reports `coroutine ... was never awaited` against a factory "
        "whose call phase simply used its whole budget"
    )
    assert not _two_phase_state.second_phase_ran


@pytest.mark.asyncio
async def test_a_coroutine_arriving_after_its_waiter_left_is_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A call that outlives its budget and THEN returns a coroutine leaks nothing.

    The cut ends the wait, not the call: the factory keeps running on its
    worker thread and can still hand back a coroutine no one will await.  That
    coroutine must be closed as it arrives, or its frame is retained and Python
    eventually reports it as never awaited.
    """
    _arm_two_phase_factory(monkeypatch, spend_s=0.0)
    resolution = asyncio.create_task(
        resolve_payload(f"{__name__}._two_phase_slow_call_factory", {}, timeout_s=0.05)
    )
    try:
        # The factory's start is observed before its cut is consumed: under
        # load a queued call can take longer than its own 0.05s budget to be
        # claimed, and the abandoned branch then cancels it unstarted, so the
        # awaitable this test exists to reclaim would never arrive.
        await wait_for_condition(
            _two_phase_call_started.is_set,
            description="the synchronous factory to start before its waiter is cut",
        )
        with pytest.raises(TimeoutError, match=r"timed out after 0\.05s"):
            await resolution
    finally:
        # Do not strand the factory thread when the timeout assertion fails.
        _two_phase_call_release.set()
        resolution.cancel()
        await asyncio.gather(resolution, return_exceptions=True)
    # The awaitable it returns arrives with nobody to await it.

    async def _awaitable_closed() -> bool:
        awaitable = _two_phase_state.awaitable
        return awaitable is not None and inspect.getcoroutinestate(awaitable) == inspect.CORO_CLOSED

    await wait_for_condition(
        _awaitable_closed,
        description="the awaitable the abandoned call returned to be closed",
        timeout=5.0,
    )
    assert not _two_phase_state.second_phase_ran


@pytest.mark.asyncio
async def test_cancelling_the_waiter_closes_an_awaitable_returned_afterwards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Outer-scope cancellation also cleans up a late coroutine result.

    The leader can cancel the resolver before its own factory deadline. The
    synchronous call cannot be interrupted, so its eventual coroutine still
    needs an owner that closes it after the cancelled waiter has left.
    """
    _arm_two_phase_factory(monkeypatch, spend_s=0.0)
    resolution = asyncio.create_task(
        resolve_payload(f"{__name__}._two_phase_slow_call_factory", {}, timeout_s=30.0)
    )
    try:
        await wait_for_condition(
            _two_phase_call_started.is_set,
            description="the synchronous factory to start before its waiter is cancelled",
        )
        resolution.cancel()
        with pytest.raises(asyncio.CancelledError):
            await resolution

        _two_phase_call_release.set()

        async def _awaitable_closed() -> bool:
            awaitable = _two_phase_state.awaitable
            return (
                awaitable is not None
                and inspect.getcoroutinestate(awaitable) == inspect.CORO_CLOSED
            )

        await wait_for_condition(
            _awaitable_closed,
            description="the coroutine returned after cancellation to be closed",
        )
        assert not _two_phase_state.second_phase_ran
    finally:
        _two_phase_call_release.set()
        resolution.cancel()
        await asyncio.gather(resolution, return_exceptions=True)


@pytest.mark.asyncio
async def test_an_exhausted_budget_cancels_a_returned_task(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A budget spent in the call phase cancels the Task the factory returns.

    The coroutine sibling of this test is closed without ever being started; a
    Task differs in exactly one way: its body is already running on the loop,
    so declining to await it leaves that body alive behind the ``TimeoutError``
    the schedule records.  The refuse-to-await branch therefore cancels the
    Task and lets that cancellation land before raising, the same ownership
    the ``asyncio.wait_for`` one line below it would have exercised.
    """
    _arm_two_phase_factory(monkeypatch, spend_s=1.5)
    task = asyncio.create_task(asyncio.sleep(60))
    _two_phase_state.task = task
    try:
        with pytest.raises(
            TimeoutError, match=r"timed out after 1s: its whole budget was spent"
        ) as exc_info:
            await resolve_payload(f"{__name__}._two_phase_task_factory", {}, timeout_s=1.0)

        assert f"{__name__}._two_phase_task_factory" in str(exc_info.value)
        assert task.cancelled(), (
            "the caller received its TimeoutError while the factory's Task kept "
            "running: work the budget never covered outlived the refusal"
        )
    finally:
        # Never strand the 60s sleeper, whatever the assertion above says.
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
async def test_cancelling_the_waiter_cancels_a_task_returned_afterwards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Outer-scope cancellation also reclaims a late Task result.

    The abandoned call finishes on its worker thread after the waiter is gone,
    and a Task it hands back keeps running on the loop unless something stops
    it there.  The reclaim runs on that worker thread, so the cancellation it
    owes must be scheduled on the Task's own loop: ``Future.cancel`` is not
    thread-safe to call from the executor thread that completed the call.
    """
    _arm_two_phase_factory(monkeypatch, spend_s=0.0)
    task = asyncio.create_task(asyncio.sleep(60))
    _two_phase_state.task = task
    resolution = asyncio.create_task(
        resolve_payload(f"{__name__}._two_phase_slow_call_task_factory", {}, timeout_s=30.0)
    )
    try:
        await wait_for_condition(
            _two_phase_call_started.is_set,
            description="the synchronous factory to start before its waiter is cancelled",
        )
        resolution.cancel()
        with pytest.raises(asyncio.CancelledError):
            await resolution

        _two_phase_call_release.set()

        await wait_for_condition(
            task.cancelled,
            description="the Task returned by the abandoned call to be cancelled",
        )
    finally:
        _two_phase_call_release.set()
        resolution.cancel()
        await asyncio.gather(resolution, return_exceptions=True)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
async def test_a_failed_future_returned_after_its_waiter_left_is_reaped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Release a late failed Future without an asyncio exception report.

    An idle worker must not retain the completed call's result. Once the
    factory's waiter is gone, cancellation owns the failure and the last
    reference can disappear without asyncio reporting it as unretrieved.
    """
    _arm_two_phase_factory(monkeypatch, spend_s=0.0)
    loop = asyncio.get_running_loop()
    failed = asyncio.Future[object]()
    failed.set_exception(RuntimeError("late factory failure"))
    failed_ref = weakref.ref(failed)
    failed_id = id(failed)
    _two_phase_state.task = failed
    reclaimed = asyncio.Event()
    reports: list[object] = []
    previous_handler = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: reports.append(context.get("message")))

    cron_module = importlib.import_module("taskq.cron")
    real_reclaim = cron_module._reclaim_unawaited

    def observe_reclaim(result: object) -> None:
        real_reclaim(result)
        if id(result) == failed_id:
            # The real reclaim schedules cancellation first. This second
            # callback therefore proves the cancellation attempt has run.
            loop.call_soon_threadsafe(reclaimed.set)

    monkeypatch.setattr(cron_module, "_reclaim_unawaited", observe_reclaim)
    resolution = asyncio.create_task(
        resolve_payload(f"{__name__}._two_phase_slow_call_task_factory", {}, timeout_s=30.0)
    )
    try:
        await wait_for_condition(
            _two_phase_call_started.is_set,
            description="the synchronous factory to start before its waiter is cancelled",
        )
        resolution.cancel()
        with pytest.raises(asyncio.CancelledError):
            await resolution
        _two_phase_call_release.set()
        await asyncio.wait_for(reclaimed.wait(), timeout=5.0)

        _two_phase_state.task = None
        del failed
        gc.collect()
        await asyncio.sleep(0)
    finally:
        loop.set_exception_handler(previous_handler)
        _two_phase_call_release.set()
        resolution.cancel()
        await asyncio.gather(resolution, return_exceptions=True)
        remaining = failed_ref()
        if remaining is not None:
            remaining.cancel()
            with contextlib.suppress(Exception, asyncio.CancelledError):
                remaining.exception()

    assert failed_ref() is None, "the idle worker retained the completed call's result"
    assert "Future exception was never retrieved" not in reports, reports


# ── register_cron adds to registry; get_registered_crons returns it ──


def test_register_cron_adds_to_registry() -> None:
    """register_cron() adds to registry; get_registered_crons() returns it."""
    spec = CronScheduleSpec(
        actor="test_actor",
        cron_expr="0 * * * *",
    )
    register_cron(spec)
    registered = get_registered_crons()
    assert spec in registered


def test_register_cron_duplicate_adds_again() -> None:
    """Duplicate register_cron calls add again (registry is a list)."""
    spec = CronScheduleSpec(
        actor="dup_actor",
        cron_expr="0 * * * *",
    )
    register_cron(spec)
    register_cron(spec)
    registered = get_registered_crons()
    assert registered.count(spec) == 2


def test_register_cron_invalid_expression_raises() -> None:
    """register_cron() with invalid expression raises ValueError."""
    spec = CronScheduleSpec(actor="bad", cron_expr="not valid")
    with pytest.raises(ValueError, match="Invalid cron expression"):
        register_cron(spec)


def test_register_cron_mutually_exclusive_raises() -> None:
    """register_cron() with both payload_factory and static_payload raises ValueError."""
    spec = CronScheduleSpec(
        actor="bad",
        cron_expr="0 * * * *",
        payload_factory="a.b",
        static_payload={"k": 1},
    )
    with pytest.raises(ValueError, match="mutually exclusive"):
        register_cron(spec)


# ── get_registered_crons returns snapshot copy ──────────────────────


def test_get_registered_crons_returns_copy() -> None:
    """get_registered_crons() returns a snapshot; mutating it does not affect registry."""
    spec = CronScheduleSpec(actor="snap_actor", cron_expr="0 * * * *")
    register_cron(spec)
    snapshot = get_registered_crons()
    snapshot.clear()
    assert len(get_registered_crons()) >= 1


# ── _resolve_factory succeeds and caches ─────────────────────


def test_resolve_factory_succeeds_and_caches(monkeypatch: pytest.MonkeyPatch) -> None:
    """_resolve_factory resolves a dotted path, returns callable, caches."""
    dotted = f"{_sample_factory.__module__}.{_sample_factory.__qualname__}"
    factory = _resolve_factory(dotted)
    assert factory is _sample_factory
    assert dotted in _factory_cache
    assert _factory_cache[dotted] is _sample_factory
    cached = _resolve_factory(dotted)
    assert cached is _sample_factory


# ── _resolve_factory failure - ModuleNotFoundError ────────────


def test_resolve_factory_module_not_found() -> None:
    """_resolve_factory raises ModuleNotFoundError for nonexistent module."""
    with pytest.raises(ModuleNotFoundError):
        _resolve_factory("nonexistent.module.fn")


# ── _resolve_factory failure - AttributeError ─────────────────


def test_resolve_factory_attribute_error() -> None:
    """_resolve_factory raises AttributeError for missing attribute."""
    with pytest.raises(AttributeError):
        _resolve_factory(f"{_sample_factory.__module__}.nonexistent_attr")


# ── _resolve_factory invalid dotted path ─────────────────────────────


def test_resolve_factory_invalid_dotted_path() -> None:
    """_resolve_factory raises ImportError for a path without a dot."""
    with pytest.raises(ImportError, match="Invalid dotted path"):
        _resolve_factory("no_dots_here")


# ── ScheduleRecord roundtrips through model_validate ─────────────────


def test_schedule_record_roundtrip() -> None:
    """ScheduleRecord roundtrips through model_validate correctly."""
    now = datetime(2025, 6, 1, 12, 0, 0, tzinfo=UTC)
    from taskq._ids import new_uuid

    uid = new_uuid()
    data = {
        "id": uid,
        "actor": "my_actor",
        "cron_expr": "0 3 * * *",
        "timezone": "UTC",
        "payload_factory": None,
        "enabled": True,
        "last_fired_at": None,
        "last_fire_error": None,
        "consecutive_failures": 0,
        "next_fire_at": now,
        "metadata": {},
    }
    record = ScheduleRecord.model_validate(data)
    assert record.id == uid
    assert record.actor == "my_actor"
    assert record.consecutive_failures == 0
    assert record.next_fire_at == now
    assert record.enabled is True
    roundtripped = ScheduleRecord.model_validate(record.model_dump())
    assert roundtripped == record


# ── ScheduleRecord frozen config ─────────────────────────────────────


def test_schedule_record_frozen() -> None:
    """ScheduleRecord is frozen (ConfigDict(frozen=True))."""
    from taskq._ids import new_uuid

    record = ScheduleRecord(
        id=new_uuid(),
        actor="a",
        cron_expr="0 * * * *",
        timezone="UTC",
        payload_factory=None,
        enabled=True,
        last_fired_at=None,
        last_fire_error=None,
        consecutive_failures=0,
        next_fire_at=datetime.now(tz=UTC),
        metadata={},
    )
    with pytest.raises(ValidationError):
        record.actor = "changed"  # type: ignore[misc] # Why: deliberate mutation to verify frozen Pydantic model guard.


# ── CronScheduleSpec frozen ──────────────────────────────────────────


def test_cron_schedule_spec_frozen() -> None:
    """CronScheduleSpec is a frozen dataclass."""
    spec = CronScheduleSpec(actor="a", cron_expr="0 * * * *")
    with pytest.raises(FrozenInstanceError):
        spec.actor = "changed"  # type: ignore[misc] # Why: deliberate mutation to verify frozen dataclass guard.


# ── ScheduleHandle methods ───────────────────────────────────────────


class _StubBackend:
    """Minimal stub for ScheduleHandle method tests.

    Matches the Backend protocol signature: ``update_schedule(schedule_id, args)``.
    """

    def __init__(self) -> None:
        self.calls: list[tuple[str, UUID, object]] = []

    async def update_schedule(
        self,
        schedule_id: UUID,
        args: object,
    ) -> None:
        self.calls.append(("update", schedule_id, args))

    async def delete_schedule(self, schedule_id: UUID) -> None:
        self.calls.append(("delete", schedule_id, None))


@pytest.mark.asyncio
async def test_schedule_handle_disable() -> None:
    """ScheduleHandle.disable() delegates to backend.update_schedule with ScheduleUpdateArgs(enabled=False)."""
    from taskq._ids import new_uuid
    from taskq.backend._protocol import ScheduleUpdateArgs

    stub = _StubBackend()
    uid = new_uuid()
    handle = ScheduleHandle(
        schedule_id=uid,
        actor="a",
        cron_expr="0 * * * *",
        timezone="UTC",
        enabled=True,
        next_fire_at=datetime.now(tz=UTC),
        _backend=stub,
    )
    await handle.disable()
    assert len(stub.calls) == 1
    method, sid, args = stub.calls[0]
    assert method == "update"
    assert sid == uid
    assert isinstance(args, ScheduleUpdateArgs)
    assert args.enabled is False


@pytest.mark.asyncio
async def test_schedule_handle_enable() -> None:
    """ScheduleHandle.enable() delegates to backend.update_schedule with ScheduleUpdateArgs(enabled=True).

    The backend resets consecutive_failures and last_fire_error when enabled=True;
    the handle does not need to pass those fields explicitly.
    """
    from taskq._ids import new_uuid
    from taskq.backend._protocol import ScheduleUpdateArgs

    stub = _StubBackend()
    uid = new_uuid()
    handle = ScheduleHandle(
        schedule_id=uid,
        actor="a",
        cron_expr="0 * * * *",
        timezone="UTC",
        enabled=False,
        next_fire_at=datetime.now(tz=UTC),
        _backend=stub,
    )
    await handle.enable()
    assert len(stub.calls) == 1
    method, sid, args = stub.calls[0]
    assert method == "update"
    assert sid == uid
    assert isinstance(args, ScheduleUpdateArgs)
    assert args.enabled is True


@pytest.mark.asyncio
async def test_schedule_handle_delete() -> None:
    """ScheduleHandle.delete() delegates to backend.delete_schedule with schedule_id."""
    from taskq._ids import new_uuid

    stub = _StubBackend()
    uid = new_uuid()
    handle = ScheduleHandle(
        schedule_id=uid,
        actor="a",
        cron_expr="0 * * * *",
        timezone="UTC",
        enabled=True,
        next_fire_at=datetime.now(tz=UTC),
        _backend=stub,
    )
    await handle.delete()
    assert stub.calls == [("delete", uid, None)]


# ── ScheduleHandle frozen ────────────────────────────────────────────


def test_schedule_handle_frozen() -> None:
    """ScheduleHandle is frozen (frozen=True, slots=True)."""
    from taskq._ids import new_uuid

    handle = ScheduleHandle(
        schedule_id=new_uuid(),
        actor="a",
        cron_expr="0 * * * *",
        timezone="UTC",
        enabled=True,
        next_fire_at=datetime.now(tz=UTC),
        _backend=_StubBackend(),
    )
    with pytest.raises(FrozenInstanceError):
        handle.enabled = False  # type: ignore[misc] # Why: deliberate mutation to verify frozen dataclass guard.


# ── compute_next_fire_after always returns datetime after `after` ──


_KNOWN_EXPRESSIONS = st.sampled_from(
    [
        "*/5 * * * *",
        "0 3 * * *",
        "0 12 * * 1-5",
        "30 8 1 * *",
        "*/10 */2 * * *",
        "0 0 * * *",
        "15 14 * * 1",
        "0 22 * * 1-5",
        "* * * * *",
        "0 */6 * * *",
    ]
)

_REGEX_EXPRESSIONS = st.from_regex(r"[1-5][0-9] [0-9] \* \* \*", fullmatch=True)

_CRON_STRATEGY = _KNOWN_EXPRESSIONS | _REGEX_EXPRESSIONS


@given(expr=_CRON_STRATEGY)
@settings(max_examples=50, deadline=None)
def testcompute_next_fire_after_always_after_now(expr: str) -> None:
    """compute_next_fire_after returns datetimes strictly after `after`
    for all valid 5-field cron expressions, without raising."""
    assume(croniter.is_valid(expr))
    after = datetime.now(UTC)
    result = compute_next_fire_after(expr, "UTC", after)
    assert all(r > after for r in result)


# ── resolve_payload: static payload from metadata ─────────────────────


@pytest.mark.asyncio
async def testresolve_payload_static_from_metadata() -> None:
    """resolve_payload returns static_payload from metadata when no factory."""
    result = await resolve_payload(None, {"static_payload": {"key": "val"}})
    assert result == {"key": "val"}


@pytest.mark.asyncio
async def testresolve_payload_static_from_json_string_metadata() -> None:
    """resolve_payload parses raw_metadata when it is a truthy non-dict (JSON string)."""
    result = await resolve_payload(None, '{"static_payload": {"key": "val"}}')
    assert result == {"key": "val"}


@pytest.mark.asyncio
async def testresolve_payload_empty_dict_without_factory_or_static() -> None:
    """resolve_payload returns {} when no factory and no static_payload."""
    result = await resolve_payload(None, {})
    assert result == {}


@pytest.mark.asyncio
async def testresolve_payload_none_metadata() -> None:
    """resolve_payload returns {} when metadata is None."""
    result = await resolve_payload(None, None)
    assert result == {}


@pytest.mark.asyncio
async def testresolve_payload_factory_returns_dict() -> None:
    """resolve_payload resolves a factory that returns a dict."""
    dotted = f"{_sample_factory.__module__}.{_sample_factory.__qualname__}"
    result = await resolve_payload(dotted, {})
    assert result == {"x": 1}


@pytest.mark.asyncio
async def testresolve_payload_factory_returns_basemodel() -> None:
    """resolve_payload resolves a factory that returns a BaseModel and converts via model_dump."""
    dotted = f"{_sample_model_factory.__module__}.{_sample_model_factory.__qualname__}"
    result = await resolve_payload(dotted, {})
    assert result == {"name": "test", "count": 3}


@pytest.mark.asyncio
async def testresolve_payload_factory_returns_async() -> None:
    """resolve_payload awaits async factories."""
    dotted = f"{_async_factory.__module__}.{_async_factory.__qualname__}"
    result = await resolve_payload(dotted, {})
    assert result == {"async": "yes"}


@pytest.mark.asyncio
async def testresolve_payload_factory_unexpected_type_raises_typeerror() -> None:
    """resolve_payload raises TypeError when factory returns unexpected type."""
    dotted = f"{_bad_factory.__module__}.{_bad_factory.__qualname__}"
    with pytest.raises(TypeError, match="cron factory"):
        await resolve_payload(dotted, {})


@pytest.mark.asyncio
async def testresolve_payload_factory_import_error_propagates() -> None:
    """resolve_payload propagates ImportError from _resolve_factory."""
    with pytest.raises(ImportError):
        await resolve_payload("nonexistent.module.fn", {})


# ── Cron payload factories are isolated from the actor thread pool ─────
#
# Cron payload resolution must not depend on actor-pool availability to
# make progress. A sync factory runs off the event loop so a blocking
# factory cannot stall the loop, but the executor it runs on must not be
# the loop's default ThreadPoolExecutor - that is the same pool sync
# actor bodies check out of. Sharing it means a fleet of busy sync actors
# holding every thread stalls schedule ticks: even an instantaneous
# `def f(): return {}` cannot start until a slot frees, and the bounded
# resolution can time out while the tick holds the cron advisory lock.
# Isolation also bounds leaked threads when a factory hangs.


def _trivial_sync_factory() -> dict[str, object]:
    """Instantaneous sync factory - the case that must never wait on
    actor-pool contention at all."""
    return {}


@pytest.mark.asyncio
async def testresolve_payload_trivial_sync_factory_survives_a_saturated_actor_pool() -> None:
    """A trivial sync payload factory must resolve promptly even when every
    slot of the loop's default thread pool is held by long-running sync
    actor work.

    Cron payload resolution runs a sync factory off the event loop to keep
    a blocking factory from stalling the loop, but it must do so on an
    executor of its own. Submitting to the default pool - the one sync
    actor bodies use - makes a schedule tick's progress depend on actor
    load: an instantaneous factory queues behind saturating work and its
    bounded resolution times out while the tick holds the cron lock."""
    import concurrent.futures
    import threading

    loop = asyncio.get_running_loop()
    # Discover (and pin) the loop's default executor exactly as
    # asyncio.to_thread would create/reuse it, so max_workers is the real
    # configured size, not a guess.
    probe_started = threading.Event()
    probe_release = threading.Event()

    def _probe() -> None:
        probe_started.set()
        probe_release.wait(5.0)

    probe_future = loop.run_in_executor(None, _probe)
    assert probe_started.wait(5.0), "the probe task never started on the default executor"
    executor = loop._default_executor  # type: ignore[attr-defined]  # Why: no public accessor; this is exactly what to_thread submits to.
    assert isinstance(executor, concurrent.futures.ThreadPoolExecutor)
    max_workers = executor._max_workers  # type: ignore[attr-defined]  # Why: no public accessor for the configured pool size.
    probe_release.set()
    await asyncio.wrap_future(probe_future)

    # Saturate every worker slot with long-blocking work - standing in for
    # sync actor bodies holding the pool.
    saturators_started = [threading.Event() for _ in range(max_workers)]
    saturators_release = threading.Event()

    def _saturate(started: threading.Event) -> None:
        started.set()
        saturators_release.wait(10.0)

    saturator_futures = [
        loop.run_in_executor(None, _saturate, started) for started in saturators_started
    ]
    try:
        for started in saturators_started:
            assert started.wait(5.0), (
                "not every saturating task reached the pool - miscounted max_workers"
            )

        # Every slot is now held by simulated actor work. A cron system
        # that does not share the actor pool (or that calls a plain sync
        # factory inline) resolves a trivial factory immediately, well
        # inside a generous 3s timeout, regardless of pool saturation.
        result = await resolve_payload(
            f"{_trivial_sync_factory.__module__}.{_trivial_sync_factory.__qualname__}",
            {},
            timeout_s=3.0,
        )
        assert result == {}, (
            "resolve_payload did not return the trivial factory's payload - "
            "unexpected failure shape, not the starvation this test targets"
        )
    finally:
        saturators_release.set()
        await asyncio.gather(
            *(asyncio.wrap_future(f) for f in saturator_futures), return_exceptions=True
        )


# ── compute_next_fire_after: a seed inside a repeated (fall-back) hour ──
#
# croniter walks naive wall-clock time, so a seed sitting exactly on a
# match inside a dst overlap is invisible to the strictly-greater walk:
# the same wall-clock's later occurrence is a real next match, but naive
# comparison cannot distinguish the two and the walk jumps a year.  The
# strategies split on what that means: ``skip``/``firstof`` fire a
# repeated hour once, at the earlier occurrence - which the seed already
# is - so the next slot is genuinely next year; ``allof`` owes the later
# occurrence, so the fold-1 twin is the next fire.  Reachable in
# production whenever a leader outage or manual edit leaves
# ``next_fire_at`` on the fold-0 occurrence: the post-outage tick fires
# the earlier occurrence and, without this, the later one is silently
# lost for a year.

_OVERLAP_TZ = "America/New_York"
_OVERLAP_EXPR = "30 1 1 11 *"  # 01:30 local every Nov 1; 2026-11-01 falls back
_FOLD0_UTC = datetime(2026, 11, 1, 5, 30, tzinfo=UTC)  # 01:30 edt (first 01:30)
_FOLD1_UTC = datetime(2026, 11, 1, 6, 30, tzinfo=UTC)  # 01:30 est (second 01:30)
_NEXT_SLOT_UTC = datetime(2027, 11, 1, 5, 30, tzinfo=UTC)


def test_allof_seed_on_first_occurrence_returns_the_second() -> None:
    """The fold-0 occurrence just fired (it is the seed); ``allof`` still
    owes the fold-1 twin - a strictly later instant - so the next fire
    is the twin, not next year.

    Compared as normalized instants: the function's contract preserves
    the schedule's timezone, and a zone-aware datetime does not compare
    equal to a UTC one at the same instant in this runtime."""
    out = compute_next_fire_after(_OVERLAP_EXPR, _OVERLAP_TZ, _FOLD0_UTC, dst_strategy="allof")
    assert [d.astimezone(UTC) for d in out] == [_FOLD1_UTC], (
        f"a seed on the first occurrence of a repeated hour must return the "
        f"second occurrence ({_FOLD1_UTC}) under allof, got {out}"
    )


def test_allof_seed_on_second_occurrence_advances_to_next_slot() -> None:
    """From the fold-1 occurrence both members of the pair are consumed or
    past; the next fire is the next slot, which croniter finds correctly."""
    out = compute_next_fire_after(_OVERLAP_EXPR, _OVERLAP_TZ, _FOLD1_UTC, dst_strategy="allof")
    assert [d.astimezone(UTC) for d in out] == [_NEXT_SLOT_UTC]


@pytest.mark.parametrize("strategy", ["skip", "firstof"])
def test_single_fire_strategies_advance_one_slot_from_inside_the_overlap(
    strategy: str,
) -> None:
    """``skip``/``firstof`` fire a repeated hour once, at the earlier
    occurrence - the seed - so nothing is owed and the next slot is next
    year, from either member of the pair."""
    for seed in (_FOLD0_UTC, _FOLD1_UTC):
        out = compute_next_fire_after(_OVERLAP_EXPR, _OVERLAP_TZ, seed, dst_strategy=strategy)
        assert [d.astimezone(UTC) for d in out] == [_NEXT_SLOT_UTC], (
            f"{strategy} from {seed}: got {out}"
        )


def test_allof_seed_inside_overlap_on_a_non_matching_wall_is_untouched() -> None:
    """A seed inside the repeated hour whose wall-clock is not a match
    takes the normal walk - the fold handling only owns the seed's own
    matched wall-clock."""
    seed = datetime(2026, 11, 1, 5, 10, tzinfo=UTC)  # 01:10 edt, inside the hour
    out = compute_next_fire_after(_OVERLAP_EXPR, _OVERLAP_TZ, seed, dst_strategy="allof")
    assert [d.astimezone(UTC) for d in out] == [_FOLD0_UTC, _FOLD1_UTC], (
        "a non-matching seed inside the fold must still see both occurrences"
    )


async def _hung_factory() -> dict[str, object]:
    """Outlives the payload-factory timeout: the wait_for cancels the
    sleep long before the return is reached."""
    await asyncio.sleep(30)
    return {}


@pytest.mark.asyncio
async def testresolve_payload_timeout_names_the_factory() -> None:
    """A hung async factory's TimeoutError must name the dotted factory
    path - the schedule's error text is the only place an operator sees
    WHICH factory hung."""
    dotted = f"{_hung_factory.__module__}.{_hung_factory.__qualname__}"
    with pytest.raises(TimeoutError, match="timed out after 5s") as exc_info:
        await resolve_payload(dotted, {})
    assert dotted in str(exc_info.value)


# ── resolve_payload: a coroutine-function factory needs only the loop ──
#
# Running a factory off the event loop exists to protect the loop from a
# sync factory that blocks. A coroutine function needs no such protection:
# calling it does not run the body, it only constructs a coroutine object,
# and that construction never blocks. Routing that call through the
# default thread pool buys nothing and couples cron payload resolution to
# a pool sync actor bodies also check out of, so a busy fleet of sync
# actors can stall a cron tick that has no blocking work at all.


async def _immediate_async_factory() -> dict[str, object]:
    """A coroutine-function factory that awaits nothing and returns at once."""
    return {"ok": True}


@pytest.mark.asyncio
async def testresolve_payload_async_factory_resolves_off_the_shared_thread_pool() -> None:
    """A coroutine-function payload factory must resolve promptly even when
    every worker of the loop's default thread pool is checked out.

    Calling a coroutine function only constructs a coroutine object, so
    resolution needs the event loop and nothing else. Submitting that call
    to the default executor makes it queue behind whatever holds the pool
    -- sync actor bodies run there too -- and a trivially fast cron
    payload can then miss its per-factory deadline while the tick holds
    the cron advisory lock.
    """
    import time

    loop = asyncio.get_running_loop()
    # The default executor is created lazily on first use; touch it, then
    # read its real configured size. Saturating exactly that many workers
    # matters: extra submissions would queue behind the blockers and
    # deadlock this test's own setup, since none of them release early.
    probe = await loop.run_in_executor(None, lambda: None)
    del probe
    executor = loop._default_executor  # type: ignore[attr-defined]  # Why: no public accessor; this is exactly what to_thread submits to.
    n_blockers = executor._max_workers  # type: ignore[attr-defined]  # Why: no public accessor for the configured pool size.

    release = asyncio.Event()
    started = asyncio.Event()
    starts_remaining = n_blockers

    def _block_until_released() -> None:
        nonlocal starts_remaining
        starts_remaining -= 1
        if starts_remaining == 0:
            loop.call_soon_threadsafe(started.set)
        while not release.is_set():
            time.sleep(0.01)

    blocker_futures = [loop.run_in_executor(None, _block_until_released) for _ in range(n_blockers)]
    try:
        await asyncio.wait_for(started.wait(), timeout=5.0)

        dotted = f"{_immediate_async_factory.__module__}.{_immediate_async_factory.__qualname__}"
        t0 = time.monotonic()
        result = await asyncio.wait_for(resolve_payload(dotted, {}), timeout=2.0)
        elapsed = time.monotonic() - t0

        assert result == {"ok": True}
        # Derived bound: the factory call must be made directly on the event
        # loop — a loop turn, microseconds. The enclosing wait_for budget is
        # 2.0 s; this 1.0 s pin is half of that: if the call were submitted to
        # the saturated thread pool instead, the executor queue wait alone
        # would consume the full budget and trip this first.
        assert elapsed < 1.0, (
            f"resolving a coroutine-function factory took {elapsed:.2f}s with the "
            "default thread pool saturated -- the factory call is being submitted "
            "to that pool instead of being made directly on the event loop"
        )
    finally:
        release.set()
        for fut in blocker_futures:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(fut, timeout=5.0)


# ── A hung factory strands threads outside the actor pool ──────────────
#
# A sync factory that never returns is cut off at the per-factory
# deadline, but the thread already running it cannot be interrupted: it
# stays parked inside the factory. A schedule whose factory hangs every
# fire strands one such thread per tick, and cron ticks forever. Those
# stranded threads must come from cron's own bounded pool, never from the
# pool sync actor bodies check out of - otherwise one permanently hung
# schedule silently eats the fleet's actor execution capacity, a
# slow-motion outage no cron metric reports.


_HUNG_FACTORY_RELEASE = threading.Event()
"""Release flag for :func:`_hung_sync_factory` - module scope because the
factory is resolved by dotted path, so the test can only reach it here."""


def _hung_sync_factory() -> dict[str, object]:
    """Sync factory that blocks until the test releases it, recording the
    thread it was parked on so the test can identify that thread's pool."""
    current = threading.current_thread()
    _HUNG_PARKED_THREADS.append(current)
    _HUNG_FACTORY_ACTIVE.append(current)
    try:
        _HUNG_FACTORY_RELEASE.wait(60.0)
        return {}
    finally:
        _HUNG_FACTORY_ACTIVE.remove(current)


_HUNG_PARKED_THREADS: list[threading.Thread] = []
"""Threads :func:`_hung_sync_factory` was parked on, in call order."""

_HUNG_FACTORY_ACTIVE: list[threading.Thread] = []
"""Hung-factory bodies that have started but not yet returned."""


async def _release_hung_factories() -> None:
    """Release every parked factory and wait until none is still running.

    Draining before the next test clears the shared event prevents a released
    worker from missing the release and remaining parked into that test.
    """
    _HUNG_FACTORY_RELEASE.set()
    await wait_for_condition(
        lambda: not _HUNG_FACTORY_ACTIVE,
        description="released payload factories to finish",
    )


@pytest.mark.asyncio
async def testresolve_payload_hung_factories_never_strand_actor_pool_threads() -> None:
    """Threads stranded by hung payload factories must not be the loop's
    default-executor threads.

    The per-factory deadline bounds how long a tick waits, not how long the
    factory runs: each cut-off call leaves its thread parked inside the
    factory until the factory itself returns, which a truly hung one never
    does. Cron ticks indefinitely, so one permanently hung schedule strands
    a thread per tick. If those calls run on the loop's default thread pool
    - the one sync actor bodies run on - the hung schedule steadily
    consumes the worker's own execution capacity until sync actors have no
    thread left, with nothing in the cron telemetry to explain it. Cron
    must strand only threads from a pool of its own.
    """
    _HUNG_FACTORY_RELEASE.clear()
    _HUNG_PARKED_THREADS.clear()
    loop = asyncio.get_running_loop()

    # Materialize the loop's default executor and note its threads, so a
    # parked factory thread can be attributed to that pool or not. It is
    # created lazily, exactly as asyncio.to_thread would create it.
    await loop.run_in_executor(None, lambda: None)
    default_executor = loop._default_executor  # type: ignore[attr-defined]  # Why: no public accessor; this is exactly what to_thread submits to.

    dotted = f"{_hung_sync_factory.__module__}.{_hung_sync_factory.__qualname__}"
    probes = [asyncio.create_task(resolve_payload(dotted, {}, timeout_s=30.0)) for _ in range(3)]
    try:
        # Concurrent probes with the parks observed directly: a 0.05s cut
        # races the worker's claim of a queued call, and the abandoned
        # branch then cancels it so the factory never runs - a lazily
        # started pool thread can boot slower than such a cut.
        await wait_for_condition(
            lambda: len(_HUNG_PARKED_THREADS) == 3,
            description="every hung factory to reach a thread before the pool is judged",
        )
        default_threads = set(default_executor._threads)  # type: ignore[attr-defined]  # Why: no public accessor for a pool's worker threads.
        stranded_from_actor_pool = [t for t in _HUNG_PARKED_THREADS if t in default_threads]
        assert stranded_from_actor_pool == [], (
            f"{len(stranded_from_actor_pool)} of 3 hung payload factories are "
            "parked on the loop's default executor - the same pool sync actor "
            "bodies run on. Each hung fire permanently removes one thread from "
            "actor execution capacity, so a single stuck schedule degrades "
            "unrelated work until the pool is exhausted"
        )
    finally:
        for probe in probes:
            probe.cancel()
        await asyncio.gather(*probes, return_exceptions=True)
        await _release_hung_factories()


@pytest.mark.asyncio
async def testresolve_payload_healthy_factory_survives_a_saturated_cron_pool() -> None:
    """A pool whose every thread is stranded on abandoned work must be
    retired, not queue new work behind it forever.

    The cron-dedicated factory pool is finite (_FACTORY_POOL_SIZE) and a
    stdlib executor cannot recall a parked thread, so that many hung sync
    factories strand the whole pool. Without recovery a healthy factory
    then queues behind the residue and misses every deadline for the rest
    of the process's life - cron's own contention against itself, one
    level in from where the actor-pool isolation fixed it. The contract:
    the submit path detects the fully-stranded pool, retires it loudly
    (one WARN, naming the residue), and the healthy factory resolves on a
    fresh pool. The parked threads are not reclaimed - they finish when
    their factories return, which the test's release forces so nothing
    outlives it.
    """
    import structlog.testing

    _HUNG_FACTORY_RELEASE.clear()
    _HUNG_PARKED_THREADS.clear()
    dotted = f"{_hung_sync_factory.__module__}.{_hung_sync_factory.__qualname__}"
    pool_size = _FACTORY_POOL_SIZE
    probes = [
        asyncio.create_task(resolve_payload(dotted, {}, timeout_s=30.0)) for _ in range(pool_size)
    ]
    try:
        # Saturate the dedicated cron factory pool with _FACTORY_POOL_SIZE
        # hung calls: each parks its worker thread until released. The
        # probes run concurrently with the parks observed directly, because
        # a 0.05s cut races the worker's claim of a queued call and the
        # abandoned branch then cancels it before the factory ever runs.
        await wait_for_condition(
            lambda: len(_HUNG_PARKED_THREADS) == pool_size,
            description="every hung factory to strand its own pool thread",
        )
        retired_generation_threads = list(_HUNG_PARKED_THREADS)
        # The waiters leave (cancelled here rather than by a deadline): the
        # parked calls are now abandoned residue, the shape retirement
        # exists to recognize.
        for probe in probes:
            probe.cancel()
        await asyncio.gather(*probes, return_exceptions=True)

        # A completely healthy, instantaneous factory must now resolve -
        # the saturated pool was retired instead of queueing this call
        # behind residue it could never pass.
        with structlog.testing.capture_logs() as captured:
            result = await asyncio.wait_for(
                resolve_payload(
                    f"{_trivial_sync_factory.__module__}.{_trivial_sync_factory.__qualname__}",
                    {},
                    timeout_s=5.0,
                ),
                timeout=5.0,
            )
        assert result == {}

        retired = [e for e in captured if e["event"] == "cron-factory-pool-saturated-retired"]
        assert len(retired) == 1, (
            f"expected exactly one pool-retirement WARN, got {len(retired)} - "
            "retirement must be loud (it is the only place an operator learns "
            "hung schedules stranded a pool) and must not spam per submit"
        )
        assert retired[0]["log_level"] == "warning"
        assert retired[0]["occupied"] == pool_size, (
            "the WARN must report the retired generation's occupancy as captured "
            "under the pool lock; a sample taken later races the workers"
        )
        assert retired[0]["abandoned"] == pool_size
    finally:
        for probe in probes:
            if not probe.done():
                probe.cancel()
        await asyncio.gather(*probes, return_exceptions=True)
        await _release_hung_factories()

    # The retired generation's threads leave as soon as their factories
    # return: retirement queued one exit sentinel per worker, so they do not
    # sit on the retired queue for the rest of the process's life.
    for thread in retired_generation_threads:
        thread.join(timeout=5)
        assert not thread.is_alive(), (
            "a thread of the retired generation is still parked on its queue "
            "after its factory returned: retirement never told it to exit"
        )


_SLOW_FACTORY_RELEASE = threading.Event()
_SLOW_FACTORY_STARTED: list[threading.Thread] = []


def _slow_sync_factory() -> dict[str, object]:
    """Slow-but-alive sync factory: holds its thread until the test releases it."""
    _SLOW_FACTORY_STARTED.append(threading.current_thread())
    _SLOW_FACTORY_RELEASE.wait(60.0)
    return {"slow": True}


@pytest.mark.asyncio
async def testresolve_payload_busy_but_alive_cron_pool_is_not_retired() -> None:
    """Retirement is for ABANDONED residue, not busyness: a pool whose
    threads are all occupied by slow-but-alive factories their waiters
    still await must serve a queued call as soon as a thread frees, and
    must not be retired out from under live work.
    """
    import structlog.testing

    pool_size = _FACTORY_POOL_SIZE
    dotted_slow = f"{_slow_sync_factory.__module__}.{_slow_sync_factory.__qualname__}"
    dotted_trivial = f"{_trivial_sync_factory.__module__}.{_trivial_sync_factory.__qualname__}"
    _SLOW_FACTORY_RELEASE.clear()
    _SLOW_FACTORY_STARTED.clear()
    slow = [
        asyncio.create_task(resolve_payload(dotted_slow, {}, timeout_s=5.0))
        for _ in range(pool_size)
    ]
    healthy: asyncio.Task[dict[str, object]] | None = None
    try:
        await wait_for_condition(
            lambda: len(_SLOW_FACTORY_STARTED) == pool_size,
            description="every slow factory to occupy its pool thread",
        )
        with structlog.testing.capture_logs() as captured:
            # Queue a healthy call behind live work: it resolves as soon as
            # the release below frees the first slow call's thread.
            healthy = asyncio.create_task(resolve_payload(dotted_trivial, {}, timeout_s=5.0))
            # One loop turn lets the healthy task submit behind the occupied
            # workers before the slow factories are released.
            await asyncio.sleep(0)
            _SLOW_FACTORY_RELEASE.set()
            results = await asyncio.wait_for(asyncio.gather(*slow, healthy), timeout=10.0)
    finally:
        _SLOW_FACTORY_RELEASE.set()
        await asyncio.gather(
            *slow,
            *(() if healthy is None else (healthy,)),
            return_exceptions=True,
        )
    assert results[:pool_size] == [{"slow": True}] * pool_size
    assert results[pool_size] == {}
    assert not [e for e in captured if e["event"] == "cron-factory-pool-saturated-retired"], (
        "a busy-but-alive pool was retired - retirement is only for pools "
        "whose every thread is stranded on work nobody waits for"
    )


# ── The factory executor: daemon workers, bounded residue ───────────
#
# A sync payload factory that never returns cannot be interrupted: its
# deadline only stops the waiter, leaving the thread parked until the
# factory itself returns. Those threads are why the executor is cron's own
# (never the loop's default pool, where sync actor bodies run) and why it
# is bounded: an interpreter waiting for them never exits, and a process
# spawning them without limit runs out of threads. The contracts below are
# pinned on the executor directly where the contract is the executor's own
# (admission, retirement, cancelled queued work), and through
# resolve_payload where the contract is cron's.

_FACTORY_BODY_RUNS: list[str] = []
"""Payload-factory bodies that actually ran, so a skipped call is observable."""


def _recording_factory() -> dict[str, object]:
    _FACTORY_BODY_RUNS.append("ran")
    return {}


def _exiting_sync_factory() -> dict[str, object]:
    """A sync factory whose own code calls ``sys.exit()``."""
    raise SystemExit("factory exited")


def _gated_factory(
    gate: threading.Event, started: threading.Event
) -> Callable[[], dict[str, object]]:
    """A factory that holds its thread until the test opens *gate*."""

    def factory() -> dict[str, object]:
        started.set()
        gate.wait(60.0)
        return {}

    return factory


def _test_executor(pending_limit: int) -> _DaemonFactoryExecutor:
    """A single-worker executor for the executor-contract tests."""
    return _DaemonFactoryExecutor(
        max_workers=1, pending_limit=pending_limit, thread_name_prefix="taskq-test-factory"
    )


def test_executor_skips_a_queued_call_whose_waiter_cancelled() -> None:
    """A call cancelled before a thread reaches it runs nothing.

    The waiter is gone, so running the body would enter user code nobody
    wants the result of and hold a thread a waiting call could have had.
    The cancellation is the future's own cancel, exactly what
    ``asyncio.wrap_future`` applies when a per-factory deadline cuts a call.
    """
    executor = _test_executor(pending_limit=4)
    gate = threading.Event()
    started = threading.Event()
    _FACTORY_BODY_RUNS.clear()
    try:
        first = executor.submit(_gated_factory(gate, started))
        assert started.wait(timeout=5), "the single worker never started the gating call"

        skipped = executor.submit(_recording_factory)
        assert skipped.cancel(), (
            "the queued call should still be waiting for a thread, so the "
            "waiter's cancellation applies to it"
        )

        gate.set()
        assert first.result(timeout=5) == {}
        # The queue is FIFO, so a call submitted after the cancelled one runs
        # only once the worker has passed over it.
        assert executor.submit(_recording_factory).result(timeout=5) == {}
    finally:
        gate.set()
        executor.shutdown(wait=True)

    assert _FACTORY_BODY_RUNS == ["ran"], (
        "the cancelled call ran its body: a call nobody waits for still entered "
        "user code and occupied a pool thread"
    )


@pytest.mark.asyncio
async def test_an_exhausted_budget_cancels_a_factory_still_queued() -> None:
    """A call that has not started must not run after its waiter times out.

    Submission and the first clock read are separate steps. If the budget is
    already gone at that read, the wrapped executor future still needs the same
    cancellation ``wait_for`` would have applied, or a queued factory runs when
    a thread eventually frees despite its caller already receiving TimeoutError.
    """
    dotted_slow = f"{_slow_sync_factory.__module__}.{_slow_sync_factory.__qualname__}"
    dotted_recording = f"{_recording_factory.__module__}.{_recording_factory.__qualname__}"
    dotted_trivial = f"{_trivial_sync_factory.__module__}.{_trivial_sync_factory.__qualname__}"
    _SLOW_FACTORY_RELEASE.clear()
    _SLOW_FACTORY_STARTED.clear()
    _FACTORY_BODY_RUNS.clear()
    slow = [
        asyncio.create_task(resolve_payload(dotted_slow, {}, timeout_s=30.0))
        for _ in range(_FACTORY_POOL_SIZE)
    ]
    try:
        await wait_for_condition(
            lambda: len(_SLOW_FACTORY_STARTED) == _FACTORY_POOL_SIZE,
            description="every factory pool thread to be occupied before the timed-out call",
        )

        with pytest.raises(TimeoutError, match="whole budget"):
            await resolve_payload(dotted_recording, {}, timeout_s=0.0)

        _SLOW_FACTORY_RELEASE.set()
        await asyncio.gather(*slow)
        # FIFO draining followed by another resolved call proves the executor
        # has passed the timed-out call's queue position.
        assert await resolve_payload(dotted_trivial, {}, timeout_s=5.0) == {}
        assert _FACTORY_BODY_RUNS == [], (
            "the queued factory ran after its caller timed out: the early "
            "deadline branch never cancelled the executor future"
        )
    finally:
        _SLOW_FACTORY_RELEASE.set()
        await asyncio.gather(*slow, return_exceptions=True)


def test_executor_refuses_a_call_when_its_queue_is_full() -> None:
    """Admission is bounded and refused immediately, never blocked.

    Submits come from the event loop, so a blocking put on a full queue
    would freeze every timer behind factories that may never return. The
    refusal is a named error the caller can act on, and the refused call
    never runs.
    """
    executor = _test_executor(pending_limit=2)
    gate = threading.Event()
    started = threading.Event()
    _FACTORY_BODY_RUNS.clear()
    try:
        executor.submit(_gated_factory(gate, started))
        assert started.wait(timeout=5), "the single worker never started the gating call"
        executor.submit(_recording_factory)
        executor.submit(_recording_factory)

        with pytest.raises(RuntimeError, match="queue is full"):
            executor.submit(_recording_factory)
    finally:
        gate.set()
        executor.shutdown(wait=True)

    assert _FACTORY_BODY_RUNS == ["ran", "ran"], (
        f"expected the two admitted calls to run and the refused one not to; saw {_FACTORY_BODY_RUNS}"
    )


def test_executor_never_runs_a_call_whose_worker_failed_to_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A submission exception must not leave the factory queued to run later.

    Thread creation can fail under process-wide resource pressure. If the
    call is already queued when that happens, a later successful submission
    starts a worker that runs the refused call after its caller recorded the
    failure, producing factory side effects nobody is waiting for.
    """
    executor = _DaemonFactoryExecutor(
        max_workers=2, pending_limit=4, thread_name_prefix="taskq-test-factory"
    )
    runs: list[str] = []
    workers: list[threading.Thread] = []

    def refused_factory() -> dict[str, object]:
        runs.append("refused")
        return {}

    def admitted_factory() -> dict[str, object]:
        runs.append("admitted")
        workers.append(threading.current_thread())
        return {}

    with monkeypatch.context() as patch:

        def fail_start(self: threading.Thread) -> None:
            raise RuntimeError("cannot start worker")

        patch.setattr(threading.Thread, "start", fail_start)
        with pytest.raises(RuntimeError, match="cannot start worker"):
            executor.submit(refused_factory)

    try:
        assert executor.submit(admitted_factory).result(timeout=5) == {}
        assert runs == ["admitted"], (
            "the factory whose submission raised ran anyway on the next worker; "
            "its caller was told it was refused and stopped waiting"
        )
    finally:
        executor.shutdown(wait=False)
        for worker in workers:
            worker.join(timeout=5)
            assert not worker.is_alive()


def test_retired_generation_exits_its_idle_workers_and_refuses_new_calls() -> None:
    """Retirement closes the generation for good and lets its workers leave.

    A retired generation can never serve new work, so a submit must fail
    immediately instead of queueing a call nobody will run, and an idle
    worker must exit rather than wait on the retired queue for the rest of
    the process's life. Retiring never waits: the caller retires a
    generation precisely because a thread may be parked in a factory that
    will not return.
    """
    executor = _test_executor(pending_limit=2)
    workers: list[threading.Thread] = []

    def record_worker_thread() -> dict[str, object]:
        workers.append(threading.current_thread())
        return {}

    try:
        assert executor.submit(record_worker_thread).result(timeout=5) == {}
    finally:
        executor.shutdown(wait=False)

    assert len(workers) == 1
    workers[0].join(timeout=5)
    assert not workers[0].is_alive(), (
        "the retired generation's idle worker is still waiting on its queue: "
        "retirement never told it to exit, so every retired generation would "
        "leave its threads behind"
    )
    with pytest.raises(RuntimeError, match="is retired"):
        executor.submit(record_worker_thread)


@pytest.mark.asyncio
async def test_systemexit_from_a_sync_factory_reaches_its_waiter_and_spares_the_worker() -> None:
    """A factory's ``sys.exit()`` is carried to the waiter, not raised on the thread.

    Raised out of the worker loop it would kill that worker for the
    process's life, shrinking the pool by one silently; swallowed it would
    turn a factory bug into a successful fire with an empty payload. It is
    attached to the future instead, so the waiter sees
    ``SystemExitCarrierError`` (an ordinary exception the tick's per-schedule
    handling records) and the thread returns to the queue.
    """
    dotted_exit = f"{_exiting_sync_factory.__module__}.{_exiting_sync_factory.__qualname__}"
    with pytest.raises(SystemExitCarrierError) as exc_info:
        await resolve_payload(dotted_exit, {}, timeout_s=5.0)
    assert isinstance(exc_info.value.original, SystemExit)

    # A dead worker would leave the pool one thread short, which shows up as
    # one of a full generation's hung calls never reaching a thread.
    _HUNG_FACTORY_RELEASE.clear()
    _HUNG_PARKED_THREADS.clear()
    dotted_hung = f"{_hung_sync_factory.__module__}.{_hung_sync_factory.__qualname__}"
    probes = [
        asyncio.create_task(resolve_payload(dotted_hung, {}, timeout_s=30.0))
        for _ in range(_FACTORY_POOL_SIZE)
    ]
    try:
        # Concurrent probes with the parks observed directly: a 0.05s cut
        # races the worker's claim of a queued call, and the abandoned
        # branch then cancels it so the factory never runs - a lazily
        # started pool thread can boot slower than such a cut.
        await wait_for_condition(
            lambda: len(set(_HUNG_PARKED_THREADS)) == _FACTORY_POOL_SIZE,
            description=(
                "each hung call to reach its own thread of the generation the "
                "SystemExit factory ran on: a worker that died there leaves the "
                "generation permanently one thread short"
            ),
        )
    finally:
        for probe in probes:
            probe.cancel()
        await asyncio.gather(*probes, return_exceptions=True)
        await _release_hung_factories()


def test_interpreter_exits_after_a_hung_factory_times_out() -> None:
    """A process that times out on a permanently hung factory still exits.

    This is the failure the executor exists for, and it only shows up at the
    process boundary: a standard ``ThreadPoolExecutor``'s workers are
    non-daemon and joined at interpreter shutdown, so a factory blocked
    forever past its deadline parks the interpreter in
    ``concurrent.futures.thread._python_exit``. Process exit, and with it a
    worker's SIGTERM shutdown, then overruns whatever budget the supervisor
    allowed. The child is the real shape of it: resolve a sync factory, time
    out at the deadline, exit.
    """
    taskq_init = taskq.__file__
    assert taskq_init is not None, "taskq is a regular package, so it has a source file"
    # Pin the child to THIS checkout's tree: a shared .venv binds `taskq` to
    # whichever tree last installed it, which in a worktree is another commit.
    package_root = str(Path(taskq_init).resolve().parent.parent)
    script = textwrap.dedent(
        """
        import asyncio
        import threading

        from taskq.cron import resolve_payload


        started = threading.Event()


        def _never_returns() -> dict[str, object]:
            started.set()
            threading.Event().wait()
            return {}


        async def main() -> None:
            resolution = asyncio.create_task(
                resolve_payload("__main__._never_returns", {}, timeout_s=0.1)
            )
            if not await asyncio.to_thread(started.wait, 5):
                resolution.cancel()
                raise AssertionError("the hung factory never reached its blocking body")
            try:
                await resolution
            except TimeoutError:
                print("timed out", flush=True)
                return
            raise AssertionError("the hung factory did not time out")


        asyncio.run(main())
        """
    )
    try:
        completed = subprocess.run(  # noqa: S603  # Why: fixed argv running this interpreter on the project's own literal script; no untrusted input.
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            timeout=20,
            env={**os.environ, "PYTHONPATH": package_root},
        )
    except subprocess.TimeoutExpired:
        pytest.fail(
            "the child never exited: interpreter shutdown is waiting for the "
            "payload factory's thread, which is parked in a factory that will "
            "never return"
        )

    assert completed.returncode == 0, (
        f"the child exited {completed.returncode}\nstdout: {completed.stdout}\n"
        f"stderr: {completed.stderr}"
    )
    assert completed.stdout.strip() == "timed out", (
        f"the child did not report the factory deadline: {completed.stdout!r}"
    )


@pytest.mark.asyncio
async def test_abandoned_factory_threads_stop_at_the_process_residue_ceiling() -> None:
    """Repeated hangs stop at a process-wide ceiling instead of growing threads.

    Every retired generation brings fresh threads, so without a ceiling a
    factory that hangs on every fire lets a long-lived worker accumulate
    parked threads for the life of the process, each generation's warning
    reading like a one-off. Past the ceiling the pool must refuse loudly
    instead of retiring again, and the refusal must be temporary: a hung
    factory that finally returns frees its slot, and healthy work resumes.
    """
    _HUNG_FACTORY_RELEASE.clear()
    _HUNG_PARKED_THREADS.clear()
    dotted_hung = f"{_hung_sync_factory.__module__}.{_hung_sync_factory.__qualname__}"
    dotted_trivial = f"{_trivial_sync_factory.__module__}.{_trivial_sync_factory.__qualname__}"
    hung = 0
    refused: RuntimeError | None = None
    try:
        while True:
            resolution = asyncio.create_task(resolve_payload(dotted_hung, {}, timeout_s=30.0))
            await wait_for_condition(
                lambda hung=hung, resolution=resolution: (
                    len(_HUNG_PARKED_THREADS) > hung or resolution.done()
                ),
                description="the next factory to park or the residue ceiling to refuse it",
            )
            if resolution.done():
                # A refusal happens before the factory starts. Any other early
                # outcome is not evidence that another thread was parked.
                try:
                    await resolution
                except RuntimeError as exc:
                    refused = exc
                    break
                raise AssertionError(
                    "a factory resolution finished before its body started, "
                    "without reaching the expected residue-ceiling refusal"
                )
            # The body is now parked. Abandoning its waiter, rather than merely
            # timing out a still-queued call, is what adds one thread of residue.
            resolution.cancel()
            with pytest.raises(asyncio.CancelledError):
                await resolution
            hung += 1
            assert hung <= _FACTORY_POOL_RESIDUE_LIMIT, (
                f"{hung} hung factories each still got a thread: nothing bounds "
                "the process's parked-thread residue, so one factory that hangs "
                "on every fire adds threads until the process cannot make them"
            )
    finally:
        await _release_hung_factories()

    assert refused is not None, (
        f"{hung} hung factories each got a thread and no refusal came: the "
        "process retires generations without a residue ceiling"
    )
    assert "residue ceiling" in str(refused), (
        "the refusal must name the bound it hit, so an operator can tell a pool "
        f"that is out of threads from one that is out of queue; got {refused}"
    )
    assert dotted_hung in str(refused), (
        "the refusal must name the factory it refused, so the schedule's "
        f"recorded error points at the culprit; got {refused}"
    )
    assert hung >= _FACTORY_POOL_SIZE, (
        "the ceiling refused a replacement generation before one generation's "
        f"worth of threads could be parked (hung={hung})"
    )
    parked_threads = set(_HUNG_PARKED_THREADS)
    assert len(parked_threads) == hung, (
        f"{hung} hung calls occupied {len(parked_threads)} distinct threads: "
        "each hung call must be its own parked thread, or the count this "
        "ceiling bounds is not the thread count"
    )

    # Every generation but the live one was retired, so those threads leave as
    # soon as the release above lets their factories return (the live
    # generation keeps its threads for reuse). Joining them is also what makes
    # the recovery assertion below independent of when the released factories
    # report back: their residue is gone by the time each thread terminates.
    retired_threads = _HUNG_PARKED_THREADS[: hung - _FACTORY_POOL_SIZE]
    for thread in retired_threads:
        thread.join(timeout=5)
        assert not thread.is_alive(), (
            "a thread of a retired generation is still parked on its queue "
            "after its factory returned: retirement never told it to exit"
        )

    # The ceiling is a live count, not a one-way ratchet: with the residue
    # back under it, healthy work runs again instead of being refused for the
    # rest of the process's life.
    assert await resolve_payload(dotted_trivial, {}, timeout_s=5.0) == {}


_INDIVIDUAL_FACTORY_GATES: list[threading.Event] = []
_INDIVIDUAL_FACTORY_ACTIVE: list[threading.Event] = []


def _individually_gated_factory() -> dict[str, object]:
    """Park one factory call behind its own release gate."""
    gate = threading.Event()
    _INDIVIDUAL_FACTORY_GATES.append(gate)
    _INDIVIDUAL_FACTORY_ACTIVE.append(gate)
    try:
        gate.wait(60.0)
        return {}
    finally:
        _INDIVIDUAL_FACTORY_ACTIVE.remove(gate)


@pytest.mark.asyncio
async def test_live_calls_in_retired_generations_respect_the_residue_ceiling() -> None:
    """A retired generation's live queue must not later bypass the ceiling.

    Retirement can leave queued calls with live waiters behind its four
    abandoned workers. When those workers return, the queued calls take their
    threads and can themselves be abandoned. The process bound must account for
    that later residue when deciding whether another generation is affordable.
    """
    _INDIVIDUAL_FACTORY_GATES.clear()
    _INDIVIDUAL_FACTORY_ACTIVE.clear()
    dotted = f"{_individually_gated_factory.__module__}._individually_gated_factory"
    tasks: list[asyncio.Task[dict[str, object]]] = []

    def start_call() -> asyncio.Task[dict[str, object]]:
        task = asyncio.create_task(resolve_payload(dotted, {}, timeout_s=30.0))
        tasks.append(task)
        return task

    async def wait_for_starts(count: int) -> None:
        await wait_for_condition(
            lambda: len(_INDIVIDUAL_FACTORY_GATES) >= count,
            description=f"{count} individually gated factories to start",
        )

    async def abandon(task_group: list[asyncio.Task[dict[str, object]]]) -> None:
        for task in task_group:
            task.cancel()
        outcomes = await asyncio.gather(*task_group, return_exceptions=True)
        assert all(isinstance(outcome, asyncio.CancelledError) for outcome in outcomes), (
            f"every parked call's waiter must be cancelled; got {outcomes!r}"
        )

    try:
        # The first generation has four abandoned workers and four queued calls
        # whose waiters remain live. Three later generations are fully parked.
        first_generation = [start_call() for _ in range(2 * _FACTORY_POOL_SIZE)]
        await wait_for_starts(_FACTORY_POOL_SIZE)
        await abandon(first_generation[:_FACTORY_POOL_SIZE])
        for _ in range(3):
            started = len(_INDIVIDUAL_FACTORY_GATES)
            current = [start_call() for _ in range(_FACTORY_POOL_SIZE)]
            await wait_for_starts(started + _FACTORY_POOL_SIZE)
            await abandon(current)

        # Release the first generation's abandoned calls. Their replacements
        # start with live waiters, leaving only the three later generations,
        # twelve abandoned threads, currently counted as residue.
        for gate in _INDIVIDUAL_FACTORY_GATES[:_FACTORY_POOL_SIZE]:
            gate.set()
        await wait_for_starts(5 * _FACTORY_POOL_SIZE)

        # The next generation is created while the old live calls are not yet
        # residue. Whether it starts or is refused, abandoning those old calls
        # afterwards must never leave more than the declared number parked.
        candidate = start_call()
        await wait_for_condition(
            lambda: len(_INDIVIDUAL_FACTORY_GATES) > 5 * _FACTORY_POOL_SIZE or candidate.done(),
            description="the next factory to start or the residue ceiling to refuse it",
        )
        if candidate.done():
            with pytest.raises(RuntimeError, match="residue ceiling"):
                await candidate
        else:
            await abandon([candidate])
        await abandon(first_generation[_FACTORY_POOL_SIZE:])

        assert len(_INDIVIDUAL_FACTORY_ACTIVE) <= _FACTORY_POOL_RESIDUE_LIMIT, (
            f"{len(_INDIVIDUAL_FACTORY_ACTIVE)} factories are parked past the "
            f"{_FACTORY_POOL_RESIDUE_LIMIT}-thread ceiling: calls queued in a "
            "retired generation became residue after a replacement was admitted"
        )
    finally:
        for task in tasks:
            task.cancel()
        for gate in _INDIVIDUAL_FACTORY_GATES:
            gate.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        await wait_for_condition(
            lambda: not _INDIVIDUAL_FACTORY_ACTIVE,
            description="individually gated factories to finish",
        )
