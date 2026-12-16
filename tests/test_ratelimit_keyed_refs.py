"""Unit tests for KeyedReservationRef and RateLimitRegistry dynamic resolution.

Tests ``KeyedReservationRef`` validation, ``RateLimitRegistry._resolve_reservation_name``
dynamic key resolution/lazy registration, ``acquire_for_actor`` composing static and
keyed reservations, and ``evict_idle_keyed_reservations``. Mirrors the in-memory
(``FakeClock``-backed ``ConcurrencyReservation``) conventions of
``tests/test_ratelimit_registry.py`` and ``tests/test_ratelimit_composition.py`` - no
Redis or PG instance required, so every call passes ``pg_pool=None`` (skipping the
``ensure_slots()`` call ``_resolve_reservation_name`` makes when a real pool is
given - that path is exercised against real Postgres in
``tests/test_ratelimit_keyed_refs_pg.py``).
"""

import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import Enum, StrEnum

import pytest
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from taskq._ids import new_uuid
from taskq.exceptions import PayloadValidationError
from taskq.ratelimit.refs import KeyedReservationRef
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.testing.clock import FakeClock
from tests._ratelimit_pool_doubles import CheckoutTimeout, RecordingCheckout

_START = datetime(2025, 1, 1, tzinfo=UTC)


class _DefaultPayload(BaseModel):
    session_id: str


def _default_key_fn(payload: _DefaultPayload) -> str:
    return payload.session_id


def _reservation(
    name: str = "res",
    slots: int = 4,
    lease: timedelta = timedelta(seconds=10),
    clock: FakeClock | None = None,
) -> ConcurrencyReservation:
    if clock is None:
        clock = FakeClock(_START)
    return ConcurrencyReservation(name=name, slots=slots, lease=lease, clock=clock)


def _keyed_ref(
    base_name: str = "session-cap",
    slots: int = 3,
    lease: timedelta = timedelta(minutes=5),
    key_fn: Callable[[_DefaultPayload], str] = _default_key_fn,
) -> KeyedReservationRef:
    return KeyedReservationRef.typed(
        _DefaultPayload,
        base_name=base_name,
        key_fn=key_fn,
        slots=slots,
        lease=lease,
    )


# ── KeyedReservationRef validation ──────────────────────────────


class TestKeyedReservationRefValidation:
    def test_construction(self) -> None:
        ref = _keyed_ref()
        assert ref.base_name == "session-cap"
        assert ref.slots == 3
        assert ref.lease == timedelta(minutes=5)

    def test_rejects_empty_base_name(self) -> None:
        with pytest.raises(ValueError, match="base_name must not be empty"):
            _keyed_ref(base_name="")

    def test_rejects_base_name_with_space(self) -> None:
        with pytest.raises(ValueError, match="outside the allowed set"):
            _keyed_ref(base_name="session cap")

    def test_rejects_base_name_with_slash(self) -> None:
        with pytest.raises(ValueError, match="outside the allowed set"):
            _keyed_ref(base_name="session/cap")

    def test_rejects_base_name_with_control_char(self) -> None:
        with pytest.raises(ValueError, match="outside the allowed set"):
            _keyed_ref(base_name="session\tcap")

    def test_rejects_base_name_exceeding_length_cap(self) -> None:
        with pytest.raises(ValueError, match="at most 255 characters"):
            _keyed_ref(base_name="a" * 256)

    def test_accepts_valid_base_name_with_allowed_punctuation(self) -> None:
        ref = _keyed_ref(base_name="session_cap:1.0")
        assert ref.base_name == "session_cap:1.0"

    @pytest.mark.parametrize(
        "base_name",
        [
            "taskq:global:queue:evil",
            "taskq:global:partition:evil",
        ],
    )
    def test_rejects_base_name_inside_a_reserved_namespace(self, base_name: str) -> None:
        """A base_name already inside a reserved internal namespace (a queue
        cap's or a queue partition's) would derive concrete names
        (f"{base_name}:{key}") that the register() prefix guard rejects -
        failing at CONSTRUCTION surfaces the misconfiguration at startup
        instead of a per-job ValueError for every job on the actor, forever."""
        with pytest.raises(ValueError, match="reserved internal reservation namespace"):
            _keyed_ref(base_name=base_name)

    @pytest.mark.parametrize(
        "base_name",
        [
            "taskq:global:queue",
            "taskq:global:partition",
        ],
    )
    def test_rejects_base_name_that_prefix_completes_reserved_namespace(
        self, base_name: str
    ) -> None:
        """The ':' separator completes a reserved prefix: base_name
        '<prefix>' + ':' + key lands inside the namespace even though the
        base_name alone does not start with it."""
        with pytest.raises(ValueError, match="reserved internal reservation namespace"):
            _keyed_ref(base_name=base_name)

    def test_accepts_base_names_sharing_segments_with_reserved_prefix(self) -> None:
        """Names that merely SHARE segments with the reserved prefix but
        cannot derive into it must remain valid."""
        for base_name in ("taskq:global", "taskq:queue:cap", "taskq:global:queueX"):
            assert _keyed_ref(base_name=base_name).base_name == base_name

    def test_rejects_slots_below_one(self) -> None:
        with pytest.raises(ValueError, match="slots must be >= 1"):
            _keyed_ref(slots=0)

    def test_rejects_negative_slots(self) -> None:
        with pytest.raises(ValueError, match="slots must be >= 1"):
            _keyed_ref(slots=-1)

    def test_rejects_zero_lease(self) -> None:
        with pytest.raises(ValueError, match="lease must be > 0"):
            _keyed_ref(lease=timedelta(0))

    def test_rejects_negative_lease(self) -> None:
        with pytest.raises(ValueError, match="lease must be > 0"):
            _keyed_ref(lease=timedelta(seconds=-1))

    def test_accepts_slots_equal_one(self) -> None:
        ref = _keyed_ref(slots=1)
        assert ref.slots == 1


def _keyed_ref_raw(**overrides: object) -> dict[str, object]:
    raw: dict[str, object] = {
        "base_name": "session-cap",
        "key_fn": _default_key_fn,
        "payload_type": _DefaultPayload,
        "slots": 3,
        "lease": timedelta(minutes=5),
    }
    raw.update(overrides)
    return raw


_BAD_NUMBERS = [
    pytest.param(float("nan"), id="nan"),
    pytest.param(float("inf"), id="inf"),
    pytest.param(float("-inf"), id="neg-inf"),
    pytest.param(True, id="bool-true"),
    pytest.param(False, id="bool-false"),
    pytest.param("not-a-number", id="string"),
    pytest.param(None, id="none"),
]
_BAD_SLOTS = [
    0,
    -1,
    1.0,
    1.5,
    *_BAD_NUMBERS,
    pytest.param("2", id="numeric-string"),
    pytest.param(Decimal("2"), id="decimal"),
    pytest.param(10**400, id="overflow-int"),
]
_BAD_LEASES = [
    *_BAD_NUMBERS,
    pytest.param("60", id="numeric-string"),
    pytest.param(Decimal("2"), id="decimal"),
    pytest.param("PT1H", id="iso-duration-string"),
    pytest.param(10**400, id="overflow-int"),
    pytest.param(1e308, id="out-of-range-float"),
    pytest.param(1e-10, id="rounds-to-zero"),
    pytest.param(0, id="zero-seconds"),
    pytest.param(-1, id="negative-seconds"),
    pytest.param(timedelta(0), id="zero-timedelta"),
    pytest.param(timedelta(seconds=-1), id="negative-timedelta"),
]
"""Both matrices carry the discriminating inputs Pydantic's default
coercion used to accept: numeric strings and ``Decimal`` for ``slots`` and
numeric ``lease`` seconds, and the ISO-8601 duration string for ``lease``.
A revert to permissive coercion fails exactly on those rows."""


class TestKeyedReservationRefSlotsValidation:
    """``slots`` must be a strictly integral int >= 1, rejected pre-coercion
    so ``True`` never becomes one slot and ``1.5`` is never silently
    truncated, matching ``ConcurrencyReservation.__init__``'s contract."""

    @pytest.mark.parametrize("bad_slots", _BAD_SLOTS)
    def test_rejects_invalid_slots(self, bad_slots: object) -> None:
        with pytest.raises(ValidationError, match="slots") as exc_info:
            KeyedReservationRef(**_keyed_ref_raw(slots=bad_slots))
        assert exc_info.value.errors()[0]["loc"] == ("slots",)

    @pytest.mark.parametrize("bad_slots", _BAD_SLOTS)
    def test_rejects_invalid_slots_via_typed(self, bad_slots: object) -> None:
        with pytest.raises(ValidationError, match="slots"):
            KeyedReservationRef.typed(
                _DefaultPayload,
                base_name="session-cap",
                key_fn=_default_key_fn,
                slots=bad_slots,  # type: ignore[arg-type]  # Why: invalid runtime inputs deliberately bypass the static field type.
                lease=timedelta(minutes=5),
            )

    @pytest.mark.parametrize("bad_slots", _BAD_SLOTS)
    def test_rejects_invalid_slots_via_model_validate(self, bad_slots: object) -> None:
        with pytest.raises(ValidationError, match="slots"):
            KeyedReservationRef.model_validate(_keyed_ref_raw(slots=bad_slots))

    @pytest.mark.parametrize("valid_slots", [1, 3, 100])
    def test_accepts_positive_integral_slots(self, valid_slots: int) -> None:
        raw = _keyed_ref_raw(slots=valid_slots)
        assert KeyedReservationRef(**raw).slots == valid_slots
        assert KeyedReservationRef.model_validate(raw).slots == valid_slots


class TestKeyedReservationRefLeaseValidation:
    """``lease`` must be a positive duration (timedelta or numeric seconds),
    rejected pre-coercion so ``True`` never becomes a one-second lease and
    overflow/out-of-range numbers fail as a ValidationError, not an
    OverflowError."""

    @pytest.mark.parametrize("bad_lease", _BAD_LEASES)
    def test_rejects_invalid_lease(self, bad_lease: object) -> None:
        with pytest.raises(ValidationError, match="lease") as exc_info:
            KeyedReservationRef(**_keyed_ref_raw(lease=bad_lease))
        assert exc_info.value.errors()[0]["loc"] == ("lease",)

    @pytest.mark.parametrize("bad_lease", _BAD_LEASES)
    def test_rejects_invalid_lease_via_typed(self, bad_lease: object) -> None:
        with pytest.raises(ValidationError, match="lease"):
            KeyedReservationRef.typed(
                _DefaultPayload,
                base_name="session-cap",
                key_fn=_default_key_fn,
                slots=3,
                lease=bad_lease,  # type: ignore[arg-type]  # Why: invalid runtime inputs deliberately bypass the static field type.
            )

    @pytest.mark.parametrize("bad_lease", _BAD_LEASES)
    def test_rejects_invalid_lease_via_model_validate(self, bad_lease: object) -> None:
        with pytest.raises(ValidationError, match="lease"):
            KeyedReservationRef.model_validate(_keyed_ref_raw(lease=bad_lease))

    @pytest.mark.parametrize(
        ("valid_lease", "expected"),
        [
            pytest.param(timedelta(minutes=5), timedelta(minutes=5), id="timedelta"),
            pytest.param(5, timedelta(seconds=5), id="int-seconds"),
            pytest.param(0.5, timedelta(seconds=0.5), id="float-seconds"),
        ],
    )
    def test_accepts_positive_lease(self, valid_lease: object, expected: timedelta) -> None:
        raw = _keyed_ref_raw(lease=valid_lease)
        assert KeyedReservationRef(**raw).lease == expected
        assert KeyedReservationRef.model_validate(raw).lease == expected

    def test_accepts_numeric_seconds_via_typed(self) -> None:
        ref = KeyedReservationRef.typed(
            _DefaultPayload,
            base_name="session-cap",
            key_fn=_default_key_fn,
            slots=3,
            lease=0.5,
        )
        assert ref.lease == timedelta(seconds=0.5)


# ── _resolve_reservation_name: plain string passthrough ─────────


async def test_resolve_plain_string_returns_unchanged() -> None:
    """A plain str reservation ref is returned as-is by _resolve_reservation_name."""
    reg = RateLimitRegistry()
    reg.register(_reservation("gpu"))

    name = await reg._resolve_reservation_name("gpu", payload=None, pg_pool=None, settings=None)  # pyright: ignore[reportPrivateUsage] # Why: exercising private resolution helper directly, matching conftest's precedent for accessing registry internals in tests.

    assert name == "gpu"


async def test_resolve_plain_string_ignores_payload() -> None:
    """A plain str ref does not consult payload at all - works even with payload=None."""
    reg = RateLimitRegistry()
    reg.register(_reservation("gpu"))

    name = await reg._resolve_reservation_name(
        "gpu", payload={"unrelated": "data"}, pg_pool=None, settings=None
    )  # pyright: ignore[reportPrivateUsage]

    assert name == "gpu"


# ── _resolve_reservation_name: KeyedReservationRef dynamic resolution ──


async def test_resolve_keyed_ref_produces_base_name_colon_key() -> None:
    """A KeyedReservationRef resolves to f'{base_name}:{key}' and lazily registers it."""
    reg = RateLimitRegistry()
    ref = _keyed_ref(base_name="geocode-session", slots=3, lease=timedelta(minutes=5))

    name = await reg._resolve_reservation_name(
        ref, payload=_DefaultPayload(session_id="abc123"), pg_pool=None, settings=None
    )  # pyright: ignore[reportPrivateUsage]

    assert name == "geocode-session:abc123"
    registered = reg.get_reservation("geocode-session:abc123")
    assert registered.slots == 3
    assert registered.lease == timedelta(minutes=5)


async def test_resolve_keyed_ref_reuses_same_instance_for_same_key() -> None:
    """Two resolutions for the same key reuse the same registered primitive -
    not a duplicate registration."""
    reg = RateLimitRegistry()
    ref = _keyed_ref(base_name="session-cap")

    name1 = await reg._resolve_reservation_name(
        ref, payload=_DefaultPayload(session_id="s1"), pg_pool=None, settings=None
    )  # pyright: ignore[reportPrivateUsage]
    first_instance = reg.get_reservation(name1)
    assert len(reg.reservations) == 1

    name2 = await reg._resolve_reservation_name(
        ref, payload=_DefaultPayload(session_id="s1"), pg_pool=None, settings=None
    )  # pyright: ignore[reportPrivateUsage]
    second_instance = reg.get_reservation(name2)

    assert name1 == name2 == "session-cap:s1"
    assert first_instance is second_instance
    assert len(reg.reservations) == 1


async def test_resolve_keyed_ref_different_keys_register_independently() -> None:
    """Two different keys for the same ref produce two independent registry entries."""
    reg = RateLimitRegistry()
    ref = _keyed_ref(base_name="session-cap", slots=2)

    name_a = await reg._resolve_reservation_name(
        ref, payload=_DefaultPayload(session_id="a"), pg_pool=None, settings=None
    )  # pyright: ignore[reportPrivateUsage]
    name_b = await reg._resolve_reservation_name(
        ref, payload=_DefaultPayload(session_id="b"), pg_pool=None, settings=None
    )  # pyright: ignore[reportPrivateUsage]

    assert name_a == "session-cap:a"
    assert name_b == "session-cap:b"
    assert len(reg.reservations) == 2
    assert reg.get_reservation(name_a) is not reg.get_reservation(name_b)


async def test_different_keys_do_not_share_slot_capacity() -> None:
    """Two different keys for the same KeyedReservationRef are independent
    concurrency pools - exhausting one key's slots does not affect the other's.

    Pre-registers both concrete reservations with a FakeClock (in-memory
    table) for deterministic, fast slot-exhaustion assertions - the lazy
    PG-backed construction path itself is exercised separately in
    ``tests/test_ratelimit_keyed_refs_pg.py``.
    """
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    reg.register(
        ConcurrencyReservation(
            name="session-cap:a", slots=1, lease=timedelta(seconds=30), clock=clock
        )
    )
    reg.register(
        ConcurrencyReservation(
            name="session-cap:b", slots=1, lease=timedelta(seconds=30), clock=clock
        )
    )
    ref = _keyed_ref(base_name="session-cap", slots=1, lease=timedelta(seconds=30))

    acquired_a = await reg.acquire_for_actor(
        rate_limits=[],
        reservations=[ref],
        job_id=new_uuid(),
        worker_id=new_uuid(),
        payload=_DefaultPayload(session_id="a"),
        clock=clock,
    )
    assert acquired_a[0].name == "session-cap:a"

    # Key "a"'s single slot is now held; key "b" is untouched and still acquirable.
    acquired_b = await reg.acquire_for_actor(
        rate_limits=[],
        reservations=[ref],
        job_id=new_uuid(),
        worker_id=new_uuid(),
        payload=_DefaultPayload(session_id="b"),
        clock=clock,
    )
    assert acquired_b[0].name == "session-cap:b"

    from taskq.exceptions import ReservationUnavailable

    with pytest.raises(ReservationUnavailable):
        await reg.acquire_for_actor(
            rate_limits=[],
            reservations=[ref],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=_DefaultPayload(session_id="a"),
            clock=clock,
        )


async def test_resolve_keyed_ref_missing_payload_raises_value_error() -> None:
    """payload=None with a KeyedReservationRef raises ValueError."""
    reg = RateLimitRegistry()
    ref = _keyed_ref(base_name="session-cap")

    with pytest.raises(ValueError, match="no payload was provided"):
        await reg._resolve_reservation_name(ref, payload=None, pg_pool=None, settings=None)  # pyright: ignore[reportPrivateUsage]


async def test_resolve_keyed_ref_empty_key_raises_value_error() -> None:
    """key_fn returning an empty string raises ValueError."""
    reg = RateLimitRegistry()
    ref = _keyed_ref(base_name="session-cap", key_fn=lambda p: "")

    with pytest.raises(ValueError, match="returned an empty key"):
        await reg._resolve_reservation_name(
            ref, payload=_DefaultPayload(session_id="s1"), pg_pool=None, settings=None
        )  # pyright: ignore[reportPrivateUsage]


async def test_resolve_keyed_ref_key_fn_exception_propagates() -> None:
    """An exception raised by key_fn itself is not swallowed - it propagates to the
    caller of _resolve_reservation_name / acquire_for_actor."""
    reg = RateLimitRegistry()

    def _boom(payload: _DefaultPayload) -> str:
        raise RuntimeError("key derivation exploded")

    ref = _keyed_ref(base_name="session-cap", key_fn=_boom)

    with pytest.raises(RuntimeError, match="key derivation exploded"):
        await reg._resolve_reservation_name(
            ref, payload=_DefaultPayload(session_id="s1"), pg_pool=None, settings=None
        )  # pyright: ignore[reportPrivateUsage]


async def test_resolve_keyed_ref_wrong_model_type_raises_validation_error() -> None:
    """A BaseModel payload of a different type is re-validated against the
    ref's payload_type - a missing required field raises ValidationError,
    not AttributeError from key_fn accessing a non-existent attribute."""
    reg = RateLimitRegistry()
    ref = _keyed_ref(base_name="session-cap")  # key_fn does p.session_id

    class _UnrelatedPayload(BaseModel):
        unrelated: str

    with pytest.raises(PayloadValidationError):
        await reg._resolve_reservation_name(
            ref, payload=_UnrelatedPayload(unrelated="value"), pg_pool=None, settings=None
        )  # pyright: ignore[reportPrivateUsage]  # Why: exercising private resolution helper directly, matching existing test conventions.


async def test_resolve_keyed_ref_validation_errors_are_sanitized() -> None:
    """The cross-type conversion path (model_dump() → model_validate()) is
    critical - it is how a foreign BaseModel payload becomes an instance
    of ref.payload_type - and its ValidationError details follow the
    documented sanitization contract (include_url=False, include_input=False):
    the hostile-actor-controlled payload value and pydantic doc URLs must not
    ride into error_message / web admin on validation_errors."""
    reg = RateLimitRegistry()
    ref = _keyed_ref(base_name="session-cap")

    class _ForeignPayload(BaseModel):
        secret_value: str = "attacker-controlled-value"

    try:
        await reg._resolve_reservation_name(
            ref, payload=_ForeignPayload(), pg_pool=None, settings=None
        )  # pyright: ignore[reportPrivateUsage]
        raise AssertionError("expected PayloadValidationError")
    except PayloadValidationError as exc:
        errs = exc.validation_errors
        assert errs, "conversion failure must carry its error details"
        for err in errs:
            assert "input" not in err, f"unsanitized payload input leaked: {err}"
            assert "url" not in err, f"pydantic doc URL leaked: {err}"
            assert "attacker-controlled-value" not in str(err)


async def test_resolve_keyed_ref_key_fn_returning_non_str_raises_value_error() -> None:
    """key_fn returning a non-str (e.g. int) raises ValueError - a broken
    key_fn can never silently resolve to a shared/global reservation."""
    reg = RateLimitRegistry()
    ref = _keyed_ref(base_name="session-cap", key_fn=lambda p: 42)

    with pytest.raises(ValueError, match="empty key or non-string value"):
        await reg._resolve_reservation_name(
            ref, payload=_DefaultPayload(session_id="s1"), pg_pool=None, settings=None
        )  # pyright: ignore[reportPrivateUsage]


async def test_resolve_keyed_ref_str_subclass_key_uses_value_content() -> None:
    """A key_fn returning a ``str`` subclass (domain wrapper) is accepted
    and normalized to its plain-str content: the concrete name and the
    registry dict key are true ``str``, identical to returning a plain
    string."""

    class TenantKey(str):
        """Domain wrapper deriving from str."""

    reg = RateLimitRegistry()
    ref = _keyed_ref(base_name="session-cap", key_fn=lambda p: TenantKey("s1"))

    name = await reg._resolve_reservation_name(
        ref, payload=_DefaultPayload(session_id="s1"), pg_pool=None, settings=None
    )  # pyright: ignore[reportPrivateUsage]

    assert name == "session-cap:s1"
    assert type(name) is str
    assert name in reg.reservations
    assert all(type(k) is str for k in reg.reservations)


async def test_resolve_keyed_ref_str_enum_key_uses_member_value_not_repr() -> None:
    """A key_fn returning a ``str``-derived Enum member resolves to the
    member's VALUE (``'acme'``), not its Enum rendering - dict lookups,
    Redis keys, and PG text columns would all treat the member as its
    value, so the registry name must match.

    Covers both flavors: the classic ``(str, Enum)`` mixin (whose
    ``__str__``/``__format__`` render ``'Tenant.ACME'`` - the exact trap
    the key normalization guards against) and ``StrEnum``.
    """

    class Tenant(str, Enum):  # noqa: UP042  # Why: the classic (str, Enum) mixin and its __format__ trap is what this test pins. StrEnum is covered below.
        ACME = "acme"

    class TenantSE(StrEnum):
        GLOBEX = "globex"

    reg = RateLimitRegistry()
    for member, expected in ((Tenant.ACME, "acme"), (TenantSE.GLOBEX, "globex")):
        ref = _keyed_ref(base_name="session-cap", key_fn=lambda p, m=member: m)

        name = await reg._resolve_reservation_name(
            ref, payload=_DefaultPayload(session_id=expected), pg_pool=None, settings=None
        )  # pyright: ignore[reportPrivateUsage]

        assert name == f"session-cap:{expected}"
        assert type(name) is str
        assert name in reg.reservations


# ── acquire_for_actor: and-composition with keyed reservations ──


async def test_acquire_for_actor_composes_static_and_keyed_reservations() -> None:
    """A static name and a KeyedReservationRef in the same reservations list are
    both acquired - and-composition holds for mixed static/keyed lists.

    The dynamic reservation is pre-registered here with a FakeClock so that
    resolution reuses it via the existing idempotent-register path (register()
    no-ops for identical config) - deterministic and fast, in-memory only.
    """
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    static_res = _reservation("global-cap", slots=2, clock=clock)
    reg.register(static_res)
    reg.register(
        ConcurrencyReservation(
            name="session-cap:abc", slots=1, lease=timedelta(seconds=30), clock=clock
        )
    )

    ref = _keyed_ref(base_name="session-cap", slots=1, lease=timedelta(seconds=30))
    job_id = new_uuid()
    worker_id = new_uuid()

    acquired = await reg.acquire_for_actor(
        rate_limits=[],
        reservations=["global-cap", ref],
        job_id=job_id,
        worker_id=worker_id,
        payload=_DefaultPayload(session_id="abc"),
        clock=clock,
    )

    assert len(acquired) == 2
    assert acquired[0].name == "global-cap"
    assert acquired[1].name == "session-cap:abc"

    # session-cap:abc had only 1 slot and it is now held - a second acquisition
    # for the same key must be denied, proving the keyed reservation's own
    # capacity was actually consumed (not just recorded as a handle).
    from taskq.exceptions import ReservationUnavailable

    with pytest.raises(ReservationUnavailable):
        await reg.acquire_for_actor(
            rate_limits=[],
            reservations=[ref],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=_DefaultPayload(session_id="abc"),
            clock=clock,
        )


async def test_acquire_for_actor_keyed_only_still_and_composes_with_rate_limit() -> None:
    """A KeyedReservationRef alongside a rate limit still and-composes: both acquired."""
    from taskq.ratelimit.token_bucket import TokenBucket

    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    reg.register(
        ConcurrencyReservation(
            name="session-cap:xyz", slots=1, lease=timedelta(seconds=30), clock=clock
        )
    )
    reg.register(TokenBucket(name="tb", capacity=5.0, refill_per_second=1.0, backend="memory"))

    ref = _keyed_ref(base_name="session-cap", slots=1, lease=timedelta(seconds=30))
    job_id = new_uuid()
    worker_id = new_uuid()

    acquired = await reg.acquire_for_actor(
        rate_limits=["tb"],
        reservations=[ref],
        job_id=job_id,
        worker_id=worker_id,
        payload=_DefaultPayload(session_id="xyz"),
        clock=clock,
    )

    assert len(acquired) == 2
    assert acquired[0].name == "session-cap:xyz"
    assert acquired[1].name == "tb"


# ── evict_idle_keyed_reservations ────────────────────────────────


async def test_evict_idle_keyed_reservations_removes_only_stale_entries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Entries idle >= idle_for are evicted; recently-used entries are kept."""
    from importlib import import_module

    registry_mod = import_module("taskq.ratelimit.registry")

    reg = RateLimitRegistry()
    ref = _keyed_ref(base_name="session-cap")

    fake_time = 1000.0
    monkeypatch.setattr(registry_mod, "monotonic", lambda: fake_time)
    await reg._resolve_reservation_name(
        ref, payload=_DefaultPayload(session_id="stale"), pg_pool=None, settings=None
    )  # pyright: ignore[reportPrivateUsage]

    fake_time = 1100.0  # 100s later - "stale" key untouched since
    await reg._resolve_reservation_name(
        ref, payload=_DefaultPayload(session_id="fresh"), pg_pool=None, settings=None
    )  # pyright: ignore[reportPrivateUsage]

    evicted = reg.evict_idle_keyed_reservations(idle_for=timedelta(seconds=50))

    assert evicted == 1
    assert "session-cap:stale" not in reg.reservations
    assert "session-cap:fresh" in reg.reservations


async def test_evict_idle_keyed_reservations_leaves_static_reservations_untouched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A statically-registered (non-keyed) reservation is never evicted, even
    when it has been present far longer than idle_for - eviction only ever
    consults _keyed_reservation_last_used, which static registrations never
    populate."""
    from importlib import import_module

    registry_mod = import_module("taskq.ratelimit.registry")

    reg = RateLimitRegistry()
    reg.register(_reservation("static-global"))

    monkeypatch.setattr(registry_mod, "monotonic", lambda: 5000.0)

    evicted = reg.evict_idle_keyed_reservations(idle_for=timedelta(seconds=1))

    assert evicted == 0
    assert "static-global" in reg.reservations


async def test_evict_idle_keyed_reservations_returns_zero_when_nothing_stale(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No entries idle beyond the threshold - returns 0, registry unchanged."""
    from importlib import import_module

    registry_mod = import_module("taskq.ratelimit.registry")

    reg = RateLimitRegistry()
    ref = _keyed_ref(base_name="session-cap")

    monkeypatch.setattr(registry_mod, "monotonic", lambda: 42.0)
    await reg._resolve_reservation_name(
        ref, payload=_DefaultPayload(session_id="recent"), pg_pool=None, settings=None
    )  # pyright: ignore[reportPrivateUsage]

    evicted = reg.evict_idle_keyed_reservations(idle_for=timedelta(hours=1))

    assert evicted == 0
    assert "session-cap:recent" in reg.reservations


async def test_evict_idle_keyed_reservations_re_registration_after_eviction_is_idempotent() -> None:
    """A key evicted and then acquired again is re-registered - no error,
    and the registry converges back to one entry for that key."""
    reg = RateLimitRegistry()
    ref = _keyed_ref(base_name="session-cap", slots=3, lease=timedelta(minutes=5))

    await reg._resolve_reservation_name(
        ref, payload=_DefaultPayload(session_id="s1"), pg_pool=None, settings=None
    )  # pyright: ignore[reportPrivateUsage]
    reg._reservations.pop("session-cap:s1")  # pyright: ignore[reportPrivateUsage] # Why: simulating what evict_idle_keyed_reservations does, without needing monotonic control here.
    reg._keyed_reservation_last_used.pop("session-cap:s1")  # pyright: ignore[reportPrivateUsage]

    name = await reg._resolve_reservation_name(
        ref, payload=_DefaultPayload(session_id="s1"), pg_pool=None, settings=None
    )  # pyright: ignore[reportPrivateUsage]

    assert name == "session-cap:s1"
    assert len(reg.reservations) == 1


async def test_eviction_reclaims_the_denial_retry_release_wake_event(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A denied admission's retry parks on its bucket's release-wake event
    (``bucket_release_event``, the public surface the consumer's retry path
    calls after a ``ReservationUnavailable``), and every distinct keyed name
    that ever denied creates one. The event must ride the keyed lifecycle:
    eviction pops it with the same idle criterion, so N deny-evict cycles
    leave the dict at its baseline - unguarded every cycle leaves an
    asyncio.Event behind forever, unbounded in the caller-controlled key
    space (the same class the registry-entry and slot-row reclamation
    closed). A waiter holding a popped object is never stranded: the
    retry's wait is bounded and its return (wake or timeout) falls through
    to the availability re-probe, and a re-materialized bucket gets a
    fresh event. Private read Why: the dict has no public reader - the pin
    asserts its population directly, the same convention the
    ``_clean_rate_limit_registry`` guard below uses.
    """
    from importlib import import_module

    registry_mod = import_module("taskq.ratelimit.registry")

    reg = RateLimitRegistry()
    ref = _keyed_ref(base_name="session-cap")

    fake_time = 1000.0
    monkeypatch.setattr(registry_mod, "monotonic", lambda: fake_time)

    # N deny-evict cycles: materialize the keyed bucket, then the denial
    # parks its retry on the bucket's release event. Three distinct keys
    # under sustained denials is the exact high-cardinality shape.
    denied_names = [f"session-cap:s{i}" for i in range(3)]
    parked: dict[str, asyncio.Event] = {}
    for name in denied_names:
        await reg._resolve_reservation_name(  # pyright: ignore[reportPrivateUsage]
            ref,
            payload=_DefaultPayload(session_id=name.removeprefix("session-cap:")),
            pg_pool=None,
            settings=None,
        )
        parked[name] = reg.bucket_release_event(name)

    # A fresh (recently used) key denies too: its event must survive the
    # eviction pass, the pop is scoped to the evicted names, not global.
    fake_time = 1100.0  # 100s later - the s* keys are now idle-stale
    await reg._resolve_reservation_name(
        ref, payload=_DefaultPayload(session_id="fresh"), pg_pool=None, settings=None
    )  # pyright: ignore[reportPrivateUsage]
    fresh_event = reg.bucket_release_event("session-cap:fresh")

    evicted = reg.evict_idle_keyed_reservations(idle_for=timedelta(seconds=50))

    assert evicted == 3, "fixture broken: the idle keyed buckets were not evicted"
    assert set(reg._reservation_release_events) == {"session-cap:fresh"}, (  # pyright: ignore[reportPrivateUsage]
        "the denial-retry release-wake events outlived their buckets: "
        f"{sorted(reg._reservation_release_events)} - the dict grows without "
        "bound under sustained denials on high-cardinality keyed reservations"
    )
    assert reg._reservation_release_events["session-cap:fresh"] is fresh_event  # pyright: ignore[reportPrivateUsage]

    # Public-surface observable: a post-eviction denial on an evicted name
    # parks on a fresh event, never the evicted bucket's stale one.
    assert reg.bucket_release_event("session-cap:s0") is not parked["session-cap:s0"], (
        "the evicted bucket's stale release-wake event came back: the dict "
        "entry was never reclaimed, every denial on every key ever seen "
        "leaves one behind forever"
    )


# ── _clean_rate_limit_registry fixture isolation ──────────────────────


def test_singleton_keyed_tracking_dicts_empty_at_start() -> None:
    """Regression test for the ``_clean_rate_limit_registry`` autouse fixture.

    The fixture in ``tests/conftest.py`` clears the singleton
    ``registry``'s ``_keyed_reservation_last_used`` and
    ``_keyed_rate_limit_last_used`` dicts before each unit test.  If a
    prior test materialized a keyed ref against the real singleton
    (instead of a fresh local ``RateLimitRegistry()``) and the fixture
    failed to clean up, those dicts would still hold entries here.

    This is the simpler substitute for a cross-test-boundary regression
    test (which would require a nested pytest run via ``pytester``):
    a direct assertion that both dicts are empty at the start, proving
    no prior test leaked tracking state into this one.  Every test in
    this file uses a fresh local ``RateLimitRegistry()`` to avoid the
    singleton, but the fixture is the safety net for any future test
    that does not - this test guards that safety net.
    """
    from taskq.ratelimit.registry import registry as _rl

    assert len(_rl._keyed_reservation_last_used) == 0, (  # pyright: ignore[reportPrivateUsage]
        f"_keyed_reservation_last_used leaked from a prior test: "
        f"{dict(_rl._keyed_reservation_last_used)}"  # pyright: ignore[reportPrivateUsage]
    )
    assert len(_rl._keyed_rate_limit_last_used) == 0, (  # pyright: ignore[reportPrivateUsage]
        f"_keyed_rate_limit_last_used leaked from a prior test: "
        f"{dict(_rl._keyed_rate_limit_last_used)}"  # pyright: ignore[reportPrivateUsage]
    )


# ── Typed payload validation in _resolve_reservation_name ──────


class _TypedPayload(BaseModel):
    session_id: str
    region: str = "us-east-1"


class _AliasedPayload(BaseModel):
    model_config = ConfigDict(populate_by_name=True)
    session_id: str = Field(alias="sessionId")


async def test_resolve_typed_res_ref_passes_validated_model_to_key_fn() -> None:
    """A dict payload is validated via ref.payload_type.model_validate before
    being passed to key_fn - key_fn receives a BaseModel with attribute access,
    not a raw dict."""
    captured: list[BaseModel] = []
    reg = RateLimitRegistry()
    ref = KeyedReservationRef.typed(
        _TypedPayload,
        base_name="session-cap",
        key_fn=lambda p: (captured.append(p), p.session_id)[1],
        slots=3,
        lease=timedelta(minutes=5),
    )

    name = await reg._resolve_reservation_name(  # pyright: ignore[reportPrivateUsage]
        ref, payload={"session_id": "s1"}, pg_pool=None, settings=None
    )

    assert name == "session-cap:s1"
    assert isinstance(captured[0], _TypedPayload)
    assert captured[0].session_id == "s1"


async def test_resolve_typed_res_ref_applies_pydantic_defaults() -> None:
    """A dict payload missing a defaulted field gets the default applied
    during validation - key_fn can read the default value."""
    reg = RateLimitRegistry()
    captured: list[_TypedPayload] = []

    def _capturing_key_fn(payload: _TypedPayload) -> str:
        captured.append(payload)
        return f"{payload.session_id}:{payload.region}"

    ref = KeyedReservationRef.typed(
        _TypedPayload,
        base_name="session-cap",
        key_fn=_capturing_key_fn,
        slots=3,
        lease=timedelta(minutes=5),
    )

    name = await reg._resolve_reservation_name(  # pyright: ignore[reportPrivateUsage]
        ref, payload={"session_id": "s1"}, pg_pool=None, settings=None
    )

    assert name == "session-cap:s1:us-east-1"
    assert captured[0].region == "us-east-1"


async def test_resolve_typed_res_ref_applies_aliases() -> None:
    """A dict payload using wire aliases (e.g. 'sessionId') is validated
    with alias resolution - key_fn accesses the field by its Python name
    (p.session_id)."""
    reg = RateLimitRegistry()
    ref = KeyedReservationRef.typed(
        _AliasedPayload,
        base_name="session-cap",
        key_fn=lambda p: p.session_id,
        slots=3,
        lease=timedelta(minutes=5),
    )

    name = await reg._resolve_reservation_name(  # pyright: ignore[reportPrivateUsage]
        ref, payload={"sessionId": "s1"}, pg_pool=None, settings=None
    )

    assert name == "session-cap:s1"


async def test_resolve_typed_res_ref_accepts_basemodel_payload_directly() -> None:
    """A BaseModel payload of the same type as ref.payload_type is accepted
    directly - zero-cost pass-through, no re-validation."""
    reg = RateLimitRegistry()
    ref = KeyedReservationRef.typed(
        _TypedPayload,
        base_name="session-cap",
        key_fn=lambda p: p.session_id,
        slots=3,
        lease=timedelta(minutes=5),
    )

    name = await reg._resolve_reservation_name(  # pyright: ignore[reportPrivateUsage]
        ref, payload=_TypedPayload(session_id="s1"), pg_pool=None, settings=None
    )

    assert name == "session-cap:s1"


async def test_resolve_typed_res_ref_validation_error_propagates() -> None:
    """An invalid dict (missing required field) raises ValidationError from
    pydantic validation, not KeyError or AttributeError from key_fn."""
    reg = RateLimitRegistry()
    ref = KeyedReservationRef.typed(
        _TypedPayload,
        base_name="session-cap",
        key_fn=lambda p: p.session_id,
        slots=3,
        lease=timedelta(minutes=5),
    )

    with pytest.raises(PayloadValidationError):
        await reg._resolve_reservation_name(  # pyright: ignore[reportPrivateUsage]
            ref, payload={"region": "us-east-1"}, pg_pool=None, settings=None
        )


async def test_resolve_typed_res_ref_wrong_model_type_re_validates() -> None:
    """A BaseModel payload of a DIFFERENT type is re-validated against
    ref.payload_type via model_dump() → model_validate(). A compatible
    payload (extra fields ignored) resolves successfully."""

    class _CompatiblePayload(BaseModel):
        session_id: str
        extra_field: str = "ignored"

    reg = RateLimitRegistry()
    ref = KeyedReservationRef.typed(
        _TypedPayload,
        base_name="session-cap",
        key_fn=lambda p: p.session_id,
        slots=3,
        lease=timedelta(minutes=5),
    )

    name = await reg._resolve_reservation_name(  # pyright: ignore[reportPrivateUsage]
        ref,
        payload=_CompatiblePayload(session_id="s1", extra_field="x"),
        pg_pool=None,
        settings=None,
    )

    assert name == "session-cap:s1"


async def test_resolve_typed_res_ref_same_model_type_zero_cost_passthrough() -> None:
    """A BaseModel payload of the same type as ref.payload_type is passed
    directly to key_fn without re-validation - the exact same object (identity
    check)."""
    reg = RateLimitRegistry()
    captured: list[_TypedPayload] = []

    def _capturing_key_fn(payload: _TypedPayload) -> str:
        captured.append(payload)
        return payload.session_id

    ref = KeyedReservationRef.typed(
        _TypedPayload,
        base_name="session-cap",
        key_fn=_capturing_key_fn,
        slots=3,
        lease=timedelta(minutes=5),
    )

    payload = _TypedPayload(session_id="s1")
    await reg._resolve_reservation_name(  # pyright: ignore[reportPrivateUsage]
        ref, payload=payload, pg_pool=None, settings=None
    )

    assert len(captured) == 1
    assert captured[0] is payload


# ── acquire_for_actor with typed reservation refs and BaseModel/dict payloads ──


async def test_acquire_for_actor_accepts_basemodel_payload_with_typed_reservation_ref() -> None:
    """acquire_for_actor accepts a BaseModel payload with a typed reservation ref."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    reg.register(
        ConcurrencyReservation(
            name="session-cap:s1", slots=1, lease=timedelta(seconds=30), clock=clock
        )
    )
    ref = KeyedReservationRef.typed(
        _TypedPayload,
        base_name="session-cap",
        key_fn=lambda p: p.session_id,
        slots=1,
        lease=timedelta(seconds=30),
    )

    acquired = await reg.acquire_for_actor(
        rate_limits=[],
        reservations=[ref],
        job_id=new_uuid(),
        worker_id=new_uuid(),
        payload=_TypedPayload(session_id="s1"),
        clock=clock,
    )

    assert len(acquired) == 1
    assert acquired[0].name == "session-cap:s1"


async def test_acquire_for_actor_typed_reservation_ref_with_dict_payload_validates() -> None:
    """acquire_for_actor accepts a dict payload with a typed reservation ref -
    the dict is validated via model_validate before key_fn is called."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    reg.register(
        ConcurrencyReservation(
            name="session-cap:s1", slots=1, lease=timedelta(seconds=30), clock=clock
        )
    )
    ref = KeyedReservationRef.typed(
        _TypedPayload,
        base_name="session-cap",
        key_fn=lambda p: p.session_id,
        slots=1,
        lease=timedelta(seconds=30),
    )

    acquired = await reg.acquire_for_actor(
        rate_limits=[],
        reservations=[ref],
        job_id=new_uuid(),
        worker_id=new_uuid(),
        payload={"session_id": "s1"},
        clock=clock,
    )

    assert len(acquired) == 1
    assert acquired[0].name == "session-cap:s1"


async def test_keyed_reservation_materialization_bounds_pool_checkout_on_acquire() -> None:
    """First-time KeyedReservationRef materialization passes dispatcher_command_timeout
    to pg_pool.acquire via ensure_slots and unwinds cleanly on TimeoutError."""
    from taskq.settings import WorkerSettings
    from taskq.worker._consumer import (  # pyright: ignore[reportPrivateUsage]  # Why: verifies materialization TimeoutError classifies into the worker's dependency-failure family.
        _RATE_LIMIT_DEPENDENCY_EXCEPTIONS,
    )

    reg = RateLimitRegistry()
    ref = KeyedReservationRef.typed(
        _TypedPayload,
        base_name="session-cap",
        key_fn=lambda p: p.session_id,
        slots=2,
        lease=timedelta(seconds=30),
    )
    settings = WorkerSettings.load_from_dict(
        {
            "pg_dsn": "postgresql://timeout-unused",
            "schema_name": "taskq",
            "dispatcher_command_timeout": "2.75",
        }
    )
    observed_timeouts: list[float | None] = []

    class _ExhaustedPool:
        @asynccontextmanager
        async def acquire(
            self,
            *,
            timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature.
        ) -> AsyncGenerator[object, None]:
            observed_timeouts.append(timeout)
            raise TimeoutError("pool exhausted")
            yield object()  # pragma: no cover

    with pytest.raises(TimeoutError) as exc_info:
        await reg.acquire_for_actor(
            rate_limits=[],
            reservations=[ref],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=_TypedPayload(session_id="s1"),
            pg_pool=_ExhaustedPool(),  # type: ignore[arg-type]  # Why: minimal pool double testing checkout timeout propagation.
            settings=settings,
        )

    assert isinstance(exc_info.value, _RATE_LIMIT_DEPENDENCY_EXCEPTIONS)
    assert observed_timeouts == [2.75]
    assert not reg.has_reservation("session-cap:s1")
    assert not reg.has_keyed_reservations


async def test_keyed_reservation_heal_pool_timeout_propagates() -> None:
    """A pool timeout during the empty-row heal is a dependency failure,
    not ordinary reservation contention."""
    from taskq.settings import WorkerSettings

    class _DenyConn:
        async def fetchrow(self, *_args: object) -> None:
            return None

    class _DenyThenTimeoutPool:
        def __init__(self) -> None:
            self.acquire_timeouts: list[float | None] = []

        def acquire(self, *, timeout: float | None = None) -> object:
            self.acquire_timeouts.append(timeout)
            if len(self.acquire_timeouts) == 1:
                return RecordingCheckout(_DenyConn())
            return CheckoutTimeout()

    reg = RateLimitRegistry()
    ref = _keyed_ref(base_name="heal-timeout", slots=1)
    settings = WorkerSettings.load_from_dict(
        {
            "pg_dsn": "postgresql://timeout-unused",
            "schema_name": "taskq",
            "dispatcher_command_timeout": "2.75",
        }
    )
    await reg._resolve_reservation_name(  # pyright: ignore[reportPrivateUsage]  # Why: arrange the already-materialized keyed state that reaches the heal path.
        ref,
        payload=_DefaultPayload(session_id="s1"),
        pg_pool=None,
        settings=settings,
    )
    pool = _DenyThenTimeoutPool()

    with pytest.raises(TimeoutError, match="could not acquire a pool connection"):
        await reg.acquire_for_actor(
            rate_limits=[],
            reservations=[ref],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=_DefaultPayload(session_id="s1"),
            pg_pool=pool,  # type: ignore[arg-type]  # Why: duck-typed pool double at the asyncpg boundary.
            settings=settings,
        )

    assert pool.acquire_timeouts == [2.75, 2.75]


async def test_materialize_keyed_reservations_bounds_pool_checkout() -> None:
    """Concrete-name keyed reservation materialization passes dispatcher_command_timeout
    to pg_pool.acquire via ensure_slots and unwinds cleanly on TimeoutError."""
    from taskq.settings import WorkerSettings

    reg = RateLimitRegistry()
    ref = KeyedReservationRef.typed(
        _TypedPayload,
        base_name="session-cap",
        key_fn=lambda p: p.session_id,
        slots=2,
        lease=timedelta(seconds=30),
    )
    reg.register_keyed_reservation_ref(ref)
    settings = WorkerSettings.load_from_dict(
        {
            "pg_dsn": "postgresql://timeout-unused",
            "schema_name": "taskq",
            "dispatcher_command_timeout": "3.5",
        }
    )
    observed_timeouts: list[float | None] = []

    class _ExhaustedPool:
        @asynccontextmanager
        async def acquire(
            self,
            *,
            timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature.
        ) -> AsyncGenerator[object, None]:
            observed_timeouts.append(timeout)
            raise TimeoutError("pool exhausted")
            yield object()  # pragma: no cover

    with pytest.raises(TimeoutError):
        await reg.materialize_keyed_reservations(
            ["session-cap:s1"],
            settings=settings,
            pg_pool=_ExhaustedPool(),  # type: ignore[arg-type]  # Why: minimal pool double testing checkout timeout propagation.
        )

    assert observed_timeouts == [3.5]
    assert not reg.has_reservation("session-cap:s1")
    assert not reg.has_keyed_reservations
