"""Unit tests for RateLimitRef, ReservationRef, and keyed ref ``.typed()``.

Tests pydantic model construction, field defaults, the ratelimit
re-exports for the ref types, the ``.typed()`` classmethod +
required ``payload_type`` field on ``KeyedRateLimitRef`` /
``KeyedReservationRef``, and the fail-fast numeric contract on
``RateLimitRef.count`` and ``KeyedRateLimitRef.capacity`` /
``refill_per_second``.
"""

from datetime import timedelta
from decimal import Decimal

import pytest
from pydantic import BaseModel, Field, ValidationError

from taskq.constants import QUEUE_PARTITION_CONCURRENCY_PREFIX
from taskq.exceptions import PayloadValidationError
from taskq.ratelimit import RateLimitRef, ReservationRef
from taskq.ratelimit.refs import (
    KeyedRateLimitRef,
    KeyedReservationRef,
)
from taskq.ratelimit.refs import (
    RateLimitRef as RateLimitRefDirect,
)
from taskq.ratelimit.refs import (
    ReservationRef as ReservationRefDirect,
)

nan = float("nan")
inf = float("inf")


class TestRateLimitRef:
    def test_construction_with_defaults(self) -> None:
        r = RateLimitRef(name="openai")
        assert r.name == "openai"
        assert r.count == 1.0

    def test_construction_with_count(self) -> None:
        r = RateLimitRef(name="openai", count=5.0)
        assert r.count == 5.0

    def test_mutable_by_default(self) -> None:
        r = RateLimitRef(name="openai")
        r.name = "other"
        assert r.name == "other"

    def test_rejects_missing_name(self) -> None:
        with pytest.raises(ValidationError):
            RateLimitRef()  # type: ignore[call-arg]

    def test_rejects_non_string_name(self) -> None:
        with pytest.raises(ValidationError):
            RateLimitRef(name=42)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "bad_count",
    [
        pytest.param(0, id="zero"),
        pytest.param(-1, id="negative"),
        pytest.param(nan, id="nan"),
        pytest.param(inf, id="inf"),
        pytest.param(-inf, id="neg-inf"),
        pytest.param(True, id="bool-true"),
        pytest.param(False, id="bool-false"),
        pytest.param("not-a-number", id="string"),
        pytest.param("2", id="numeric-string"),
        pytest.param(Decimal("2"), id="decimal"),
        pytest.param(None, id="none"),
        pytest.param(10**400, id="overflow-int"),
    ],
)
class TestRateLimitRefCountValidation:
    """``count`` must be a finite number > 0: booleans would silently coerce
    to 1/0 tokens, NaN defeats every ``> 0`` comparison, and ints past the
    float range must fail as a ValidationError, not an OverflowError. The
    numeric-string and Decimal cases are the discriminating ones: Pydantic's
    default coercion accepted both as a count, so a revert to permissive
    coercion would trip exactly here."""

    def test_rejects_invalid_count(self, bad_count: object) -> None:
        with pytest.raises(ValidationError, match="count") as exc_info:
            RateLimitRef(name="openai", count=bad_count)  # type: ignore[arg-type]  # Why: invalid runtime inputs deliberately bypass the static field type.
        assert exc_info.value.errors()[0]["loc"] == ("count",)

    def test_rejects_invalid_count_via_model_validate(self, bad_count: object) -> None:
        with pytest.raises(ValidationError, match="count"):
            RateLimitRef.model_validate({"name": "openai", "count": bad_count})


@pytest.mark.parametrize(
    "valid_count",
    [
        pytest.param(1.0, id="float"),
        pytest.param(5, id="int"),
        pytest.param(0.5, id="fractional"),
    ],
)
def test_accepts_positive_finite_count(valid_count: float) -> None:
    assert RateLimitRef(name="openai", count=valid_count).count == valid_count
    assert (
        RateLimitRef.model_validate({"name": "openai", "count": valid_count}).count == valid_count
    )


class TestReservationRef:
    def test_construction(self) -> None:
        r = ReservationRef(name="gpu_pool")
        assert r.name == "gpu_pool"

    def test_mutable_by_default(self) -> None:
        r = ReservationRef(name="gpu_pool")
        r.name = "other"
        assert r.name == "other"

    def test_rejects_missing_name(self) -> None:
        with pytest.raises(ValidationError):
            ReservationRef()  # type: ignore[call-arg]


class TestRefReExports:
    def test_rate_limit_ref_from_ratelimit(self) -> None:
        import taskq.ratelimit as rl

        assert rl.RateLimitRef is RateLimitRefDirect

    def test_reservation_ref_from_ratelimit(self) -> None:
        import taskq.ratelimit as rl

        assert rl.ReservationRef is ReservationRefDirect


def test_keyed_refs_reject_the_partition_namespace_at_construction() -> None:
    """Both keyed ref types reject the namespace and name it accurately."""
    with pytest.raises(ValidationError) as reservation_error:
        KeyedReservationRef(
            base_name=QUEUE_PARTITION_CONCURRENCY_PREFIX,
            key_fn=lambda p: "tenant",
            payload_type=_TenantPayload,
            slots=1,
            lease=timedelta(seconds=30),
        )
    reservation_message = str(reservation_error.value)
    assert "reserved internal reservation namespace" in reservation_message
    assert "reserved queue-cap namespace" not in reservation_message

    with pytest.raises(ValidationError) as rate_limit_error:
        KeyedRateLimitRef(
            base_name=QUEUE_PARTITION_CONCURRENCY_PREFIX,
            key_fn=lambda p: "tenant",
            payload_type=_TenantPayload,
            capacity=1,
            refill_per_second=1,
        )
    rate_limit_message = str(rate_limit_error.value)
    assert "reserved internal reservation namespace" in rate_limit_message
    assert "reserved queue-cap namespace" not in rate_limit_message


# ── KeyedRateLimitRef.typed() ────────────────────────────────────


class _TenantPayload(BaseModel):
    tenant_id: str


class TestKeyedRateLimitRefTyped:
    def test_typed_stores_payload_type(self) -> None:
        ref = KeyedRateLimitRef.typed(
            _TenantPayload,
            base_name="api-per-tenant",
            key_fn=lambda p: p.tenant_id,
            capacity=10.0,
            refill_per_second=1.0,
        )
        assert ref.payload_type is _TenantPayload

    def test_construction_without_payload_type_raises_validation_error(self) -> None:
        with pytest.raises(ValidationError):
            KeyedRateLimitRef(  # type: ignore[call-arg]
                base_name="api-per-tenant",
                key_fn=lambda p: "x",
                capacity=10.0,
                refill_per_second=1.0,
            )

    def test_typed_key_fn_receives_model_not_dict(self) -> None:
        received: list[object] = []

        def _capture(p: _TenantPayload) -> str:
            received.append(p)
            return p.tenant_id

        ref = KeyedRateLimitRef.typed(
            _TenantPayload,
            base_name="api-per-tenant",
            key_fn=_capture,
            capacity=10.0,
            refill_per_second=1.0,
        )
        result = ref.key_fn(_TenantPayload(tenant_id="acme"))
        assert result == "acme"
        assert isinstance(received[0], _TenantPayload)

    def test_typed_with_backend_memory(self) -> None:
        ref = KeyedRateLimitRef.typed(
            _TenantPayload,
            base_name="api-per-tenant",
            key_fn=lambda p: p.tenant_id,
            capacity=10.0,
            refill_per_second=1.0,
            backend="memory",
        )
        assert ref.backend == "memory"

    def test_typed_with_default_field(self) -> None:
        class _PayloadWithDefault(BaseModel):
            tenant_id: str = "default-tenant"

        ref = KeyedRateLimitRef.typed(
            _PayloadWithDefault,
            base_name="api-per-tenant",
            key_fn=lambda p: p.tenant_id,
            capacity=10.0,
            refill_per_second=1.0,
        )
        model = _PayloadWithDefault()
        assert ref.key_fn(model) == "default-tenant"

    def test_typed_with_alias(self) -> None:
        class _AliasedPayload(BaseModel):
            model_config = {"populate_by_name": True}
            tenant_id: str = Field(alias="tenantId")

        ref = KeyedRateLimitRef.typed(
            _AliasedPayload,
            base_name="api-per-tenant",
            key_fn=lambda p: p.tenant_id,
            capacity=10.0,
            refill_per_second=1.0,
        )
        model = _AliasedPayload.model_validate({"tenantId": "acme"})
        assert ref.key_fn(model) == "acme"

    def test_typed_rejects_basemodel_itself_as_payload_type(self) -> None:
        with pytest.raises(ValidationError, match="concrete BaseModel subclass"):
            KeyedRateLimitRef.typed(
                BaseModel,
                base_name="api-per-tenant",
                key_fn=lambda p: "x",
                capacity=10.0,
                refill_per_second=1.0,
            )

    async def test_typed_extra_forbid_rejects_dict_with_extra_keys(self) -> None:
        """A ref whose payload_type has extra='forbid' rejects dicts
        with unexpected keys - the registry's model_validate raises
        ValidationError, not a silent acceptance."""
        from taskq.ratelimit.registry import RateLimitRegistry

        class _StrictPayload(BaseModel):
            model_config = {"extra": "forbid"}
            tenant_id: str

        ref = KeyedRateLimitRef.typed(
            _StrictPayload,
            base_name="api-per-tenant",
            key_fn=lambda p: p.tenant_id,
            capacity=10.0,
            refill_per_second=1.0,
        )
        reg = RateLimitRegistry()
        with pytest.raises(PayloadValidationError):
            await reg._resolve_rate_limit_name(  # pyright: ignore[reportPrivateUsage]
                ref,
                payload={"tenant_id": "acme", "unexpected": "field"},
                settings=None,
            )


# ── KeyedRateLimitRef numeric field validation ──────────────


_BAD_NUMBERS = [
    pytest.param(nan, id="nan"),
    pytest.param(inf, id="inf"),
    pytest.param(-inf, id="neg-inf"),
    pytest.param(True, id="bool-true"),
    pytest.param(False, id="bool-false"),
    pytest.param("not-a-number", id="string"),
    pytest.param("10", id="numeric-string"),
    pytest.param(Decimal("2"), id="decimal"),
    pytest.param(None, id="none"),
    pytest.param(10**400, id="overflow-int"),
]
"""Numeric-field rejections, including the discriminating cases Pydantic's
default coercion used to accept (``"10"``, ``Decimal("2")``): a revert to
permissive coercion fails exactly on those, not on the always-invalid ones."""


def _keyed_rate_limit_ref_kwargs(**overrides: object) -> dict[str, object]:
    kwargs: dict[str, object] = {
        "base_name": "api-per-tenant",
        "key_fn": lambda p: p.tenant_id,
        "payload_type": _TenantPayload,
        "capacity": 10.0,
        "refill_per_second": 1.0,
    }
    kwargs.update(overrides)
    return kwargs


class TestKeyedRateLimitRefNumericValidation:
    """``capacity``/``refill_per_second`` must be finite numbers in range,
    rejected pre-coercion so ``True`` never becomes a 1.0-token bucket and
    NaN never defeats the ``> 0``/``>= 0`` comparisons."""

    @pytest.mark.parametrize("bad_number", _BAD_NUMBERS)
    def test_rejects_invalid_capacity(self, bad_number: object) -> None:
        with pytest.raises(ValidationError, match="capacity") as exc_info:
            KeyedRateLimitRef(**_keyed_rate_limit_ref_kwargs(capacity=bad_number))
        assert exc_info.value.errors()[0]["loc"] == ("capacity",)

    @pytest.mark.parametrize("bad_number", _BAD_NUMBERS)
    def test_rejects_invalid_refill_per_second(self, bad_number: object) -> None:
        with pytest.raises(ValidationError, match="refill_per_second") as exc_info:
            KeyedRateLimitRef(**_keyed_rate_limit_ref_kwargs(refill_per_second=bad_number))
        assert exc_info.value.errors()[0]["loc"] == ("refill_per_second",)

    @pytest.mark.parametrize("out_of_range", [0, -1, 0.0, -1.5])
    def test_rejects_non_positive_capacity(self, out_of_range: float) -> None:
        with pytest.raises(ValidationError, match="capacity must be > 0"):
            KeyedRateLimitRef(**_keyed_rate_limit_ref_kwargs(capacity=out_of_range))

    @pytest.mark.parametrize("out_of_range", [-1, -1.5])
    def test_rejects_negative_refill_per_second(self, out_of_range: float) -> None:
        with pytest.raises(ValidationError, match="refill_per_second must be >= 0"):
            KeyedRateLimitRef(**_keyed_rate_limit_ref_kwargs(refill_per_second=out_of_range))

    @pytest.mark.parametrize("bad_number", [*_BAD_NUMBERS, 0, -1])
    def test_rejects_invalid_capacity_via_typed(self, bad_number: object) -> None:
        with pytest.raises(ValidationError, match="capacity"):
            KeyedRateLimitRef.typed(
                _TenantPayload,
                base_name="api-per-tenant",
                key_fn=lambda p: p.tenant_id,
                capacity=bad_number,  # type: ignore[arg-type]  # Why: invalid runtime inputs deliberately bypass the static field type.
                refill_per_second=1.0,
            )

    @pytest.mark.parametrize("bad_number", [*_BAD_NUMBERS, -1])
    def test_rejects_invalid_refill_per_second_via_typed(self, bad_number: object) -> None:
        with pytest.raises(ValidationError, match="refill_per_second"):
            KeyedRateLimitRef.typed(
                _TenantPayload,
                base_name="api-per-tenant",
                key_fn=lambda p: p.tenant_id,
                capacity=10.0,
                refill_per_second=bad_number,  # type: ignore[arg-type]  # Why: invalid runtime inputs deliberately bypass the static field type.
            )

    @pytest.mark.parametrize("bad_number", [*_BAD_NUMBERS, 0, -1])
    def test_rejects_invalid_capacity_via_model_validate(self, bad_number: object) -> None:
        raw = _keyed_rate_limit_ref_kwargs(capacity=bad_number)
        with pytest.raises(ValidationError, match="capacity"):
            KeyedRateLimitRef.model_validate(raw)

    @pytest.mark.parametrize("bad_number", [*_BAD_NUMBERS, -1])
    def test_rejects_invalid_refill_per_second_via_model_validate(self, bad_number: object) -> None:
        raw = _keyed_rate_limit_ref_kwargs(refill_per_second=bad_number)
        with pytest.raises(ValidationError, match="refill_per_second"):
            KeyedRateLimitRef.model_validate(raw)

    @pytest.mark.parametrize(
        "valid_fields",
        [
            pytest.param({"capacity": 10.0, "refill_per_second": 0.0}, id="fixed-quota"),
            pytest.param({"capacity": 10.0, "refill_per_second": 1e-15}, id="tiny-refill"),
            pytest.param({"capacity": 10, "refill_per_second": 1}, id="ints"),
        ],
    )
    def test_accepts_valid_numeric_fields(self, valid_fields: dict[str, float]) -> None:
        raw = _keyed_rate_limit_ref_kwargs(**valid_fields)
        for ref in (KeyedRateLimitRef(**raw), KeyedRateLimitRef.model_validate(raw)):
            assert ref.capacity == valid_fields["capacity"]
            assert ref.refill_per_second == valid_fields["refill_per_second"]


# ── KeyedReservationRef.typed() ──────────────────────────────────


class _SessionPayload(BaseModel):
    session_id: str


class TestKeyedReservationRefTyped:
    def test_typed_stores_payload_type(self) -> None:
        ref = KeyedReservationRef.typed(
            _SessionPayload,
            base_name="session-cap",
            key_fn=lambda p: p.session_id,
            slots=3,
            lease=timedelta(minutes=5),
        )
        assert ref.payload_type is _SessionPayload

    def test_construction_without_payload_type_raises_validation_error(self) -> None:
        with pytest.raises(ValidationError):
            KeyedReservationRef(  # type: ignore[call-arg]
                base_name="session-cap",
                key_fn=lambda p: "x",
                slots=3,
                lease=timedelta(minutes=5),
            )

    def test_typed_key_fn_receives_model_not_dict(self) -> None:
        received: list[object] = []

        def _capture(p: _SessionPayload) -> str:
            received.append(p)
            return p.session_id

        ref = KeyedReservationRef.typed(
            _SessionPayload,
            base_name="session-cap",
            key_fn=_capture,
            slots=3,
            lease=timedelta(minutes=5),
        )
        result = ref.key_fn(_SessionPayload(session_id="s1"))
        assert result == "s1"
        assert isinstance(received[0], _SessionPayload)

    def test_typed_with_default_field(self) -> None:
        class _PayloadWithDefault(BaseModel):
            session_id: str = "default-session"

        ref = KeyedReservationRef.typed(
            _PayloadWithDefault,
            base_name="session-cap",
            key_fn=lambda p: p.session_id,
            slots=3,
            lease=timedelta(minutes=5),
        )
        model = _PayloadWithDefault()
        assert ref.key_fn(model) == "default-session"

    def test_typed_with_alias(self) -> None:
        class _AliasedPayload(BaseModel):
            model_config = {"populate_by_name": True}
            session_id: str = Field(alias="sessionId")

        ref = KeyedReservationRef.typed(
            _AliasedPayload,
            base_name="session-cap",
            key_fn=lambda p: p.session_id,
            slots=3,
            lease=timedelta(minutes=5),
        )
        model = _AliasedPayload.model_validate({"sessionId": "s1"})
        assert ref.key_fn(model) == "s1"

    def test_typed_rejects_basemodel_itself_as_payload_type(self) -> None:
        with pytest.raises(ValidationError, match="concrete BaseModel subclass"):
            KeyedReservationRef.typed(
                BaseModel,
                base_name="session-cap",
                key_fn=lambda p: "x",
                slots=3,
                lease=timedelta(minutes=5),
            )

    async def test_typed_extra_forbid_rejects_dict_with_extra_keys(self) -> None:
        """A ref whose payload_type has extra='forbid' rejects dicts
        with unexpected keys through the registry."""
        from taskq.ratelimit.registry import RateLimitRegistry

        class _StrictPayload(BaseModel):
            model_config = {"extra": "forbid"}
            session_id: str

        ref = KeyedReservationRef.typed(
            _StrictPayload,
            base_name="session-cap",
            key_fn=lambda p: p.session_id,
            slots=3,
            lease=timedelta(minutes=5),
        )
        reg = RateLimitRegistry()
        with pytest.raises(PayloadValidationError):
            await reg._resolve_reservation_name(  # pyright: ignore[reportPrivateUsage]
                ref,
                payload={"session_id": "s1", "unexpected": "field"},
                pg_pool=None,
                settings=None,
            )

    async def test_typed_empty_key_error_does_not_embed_payload(self) -> None:
        """Reservation-side twin of the key-validation sanitize contract:
        the key_fn empty/non-str ValueError propagates into persisted
        error_message (job row / web admin), so it must not embed payload
        values - including the model_dump of a validated model payload."""
        from taskq.ratelimit.registry import RateLimitRegistry

        canary = "TOP-SECRET-canary-d4e5f6"
        ref = KeyedReservationRef.typed(
            _SessionPayload,
            base_name="session-cap",
            key_fn=lambda p: "",
            slots=3,
            lease=timedelta(minutes=5),
        )
        reg = RateLimitRegistry()
        with pytest.raises(ValueError, match="an empty key or non-string value") as exc_info:
            await reg._resolve_reservation_name(  # pyright: ignore[reportPrivateUsage]
                ref,
                payload=_SessionPayload(session_id=canary),
                pg_pool=None,
                settings=None,
            )

        assert canary not in str(exc_info.value)
