"""Tests for the :func:`actor` decorator and :class:`ActorRef`.

Actor decorator parameter validation and field propagation.
"""

import importlib
import inspect
from collections.abc import Sequence
from datetime import timedelta

import pytest
import structlog.testing
from pydantic import BaseModel

from taskq._tags import merge_tags
from taskq.actor import ActorRef, actor
from taskq.actor_config import UNSET, Unset, actor_config_from_ref
from taskq.backend import JobRow
from taskq.client._args import build_enqueue_args
from taskq.context import JobContext
from taskq.retry import RetryPolicy


class SimplePayload(BaseModel):
    x: int


# ── Positive: max_concurrent parameter ─────────────────────────────────


def test_max_concurrent_explicit_value() -> None:
    """@actor(max_concurrent=4) produces an ActorRef with max_concurrent == 4."""

    @actor(max_concurrent=4)
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.max_concurrent == 4
    assert my_actor.metadata == {}


def test_max_concurrent_default_is_none() -> None:
    """Omitting max_concurrent leaves the resolved max_concurrent ``None`` (unbounded)."""

    @actor
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.max_concurrent is None


def test_max_concurrent_zero_accepted() -> None:
    """@actor(max_concurrent=0) is accepted (drain mode)."""

    @actor(max_concurrent=0)
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.max_concurrent == 0


def test_max_concurrent_declaration_is_tri_state() -> None:
    """Omitting the cap, explicit ``None`` and a numeric cap stay distinct.

    The resolved runtime cap is ``None`` for both of the first two, but only
    the explicit ``None`` may clear a stored cap on boot, so the declaration
    is carried separately.
    """

    @actor
    async def omitted(payload: SimplePayload) -> None:
        pass

    assert isinstance(omitted.declared_max_concurrent, Unset)
    assert omitted.max_concurrent is None

    @actor(max_concurrent=None)
    async def explicit_uncap(payload: SimplePayload) -> None:
        pass

    assert explicit_uncap.declared_max_concurrent is None
    assert explicit_uncap.max_concurrent is None

    @actor(max_concurrent=5)
    async def capped(payload: SimplePayload) -> None:
        pass

    assert capped.declared_max_concurrent == 5
    assert capped.max_concurrent == 5


# ── Positive: metadata parameter ───────────────────────────────────────


def test_metadata_round_trip() -> None:
    """@actor(metadata={...}) round-trips the dict value."""

    @actor(metadata={"retention_days": 30})
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.metadata["retention_days"] == 30


@pytest.mark.parametrize("value", [0, 999_999_999])
def test_retention_days_integer_boundaries(value: int) -> None:
    @actor(metadata={"retention_days": value})
    async def my_actor(payload: SimplePayload) -> None:
        pass

    assert my_actor.metadata["retention_days"] == value


def test_retention_days_digit_string_preserves_caller_metadata() -> None:
    metadata: dict[str, object] = {"retention_days": "30", "owner": "ops"}

    @actor(metadata=metadata)
    async def my_actor(payload: SimplePayload) -> None:
        pass

    assert metadata == {"retention_days": "30", "owner": "ops"}
    assert my_actor.metadata is metadata
    assert my_actor.metadata == {"retention_days": "30", "owner": "ops"}


def test_retention_days_accepts_long_zero_padded_digit_string() -> None:
    value = "0" * 5_000 + "30"

    @actor(metadata={"retention_days": value})
    async def my_actor(payload: SimplePayload) -> None:
        pass

    assert my_actor.metadata["retention_days"] == value


@pytest.mark.parametrize(
    "value",
    [-1, 1_000_000_000, True, False, 1.5, "", " ", "-1", "+1", "1.0", "thirty"],
)
def test_invalid_retention_days_raises_at_decoration(value: object) -> None:
    with pytest.raises(ValueError, match=r"metadata\.retention_days"):

        @actor(metadata={"retention_days": value})
        async def my_actor(payload: SimplePayload) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: only exists to test decoration-time validation; never called.
            pass


def test_metadata_default_is_empty_dict() -> None:
    """@actor() produces metadata == {}."""

    @actor
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.metadata == {}


# ── Metadata isolation ─────────────────────────────────────────────────


def test_metadata_not_shared_between_refs() -> None:
    """Each ActorRef carries its own metadata dict - no shared mutable default."""

    @actor
    async def actor_a(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    @actor
    async def actor_b(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert isinstance(actor_a, ActorRef)
    assert isinstance(actor_b, ActorRef)
    assert actor_a.metadata == {}
    assert actor_b.metadata == {}

    actor_a.metadata["tag"] = "x"
    assert actor_b.metadata == {}
    assert "tag" not in actor_b.metadata
    assert actor_a.metadata["tag"] == "x"


# ── Validation: negative max_concurrent ────────────────────────────────


def test_max_concurrent_negative_raises_value_error() -> None:
    """@actor(max_concurrent=-1) raises ValueError."""

    with pytest.raises(ValueError, match="max_concurrent"):

        @actor(max_concurrent=-1)
        async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: only exists to test decoration-time validation; never called.
            pass


# ── Validation: bad metadata type ──────────────────────────────────────


def test_metadata_not_a_dict_raises_type_error() -> None:
    """@actor(metadata='not a dict') raises TypeError."""

    with pytest.raises(TypeError, match="metadata"):

        @actor(metadata="not a dict")  # type: ignore[arg-type]  # Why: deliberately passing wrong type to test runtime validation.
        async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: only exists to test decoration-time validation; never called.
            pass


# ── Docstring content assertion ────────────────────────────────────────


def test_actor_docstring_contains_bounded_overcount_text() -> None:
    """The actor() docstring contains the bounded over-count formula text."""
    doc = inspect.getdoc(actor)
    assert doc is not None
    normalized = " ".join(doc.split())
    assert (
        "max_concurrent may transiently exceed configured value by up to "
        "(num_active_producers - 1) * max_concurrent per actor under heavy "
        "contention"
    ) in normalized


def test_actorref_max_concurrent_docstring_contains_bounded_overcount_text() -> None:
    """ActorRef.max_concurrent attribute docstring contains the bounded over-count text."""
    doc = inspect.getdoc(ActorRef)
    assert doc is not None
    normalized = " ".join(doc.split())
    assert (
        "max_concurrent may transiently exceed configured value by up to "
        "(num_active_producers - 1) * max_concurrent per actor under heavy "
        "contention"
    ) in normalized


# ── Positive: singleton parameter ──────────────────────────────────────


def test_singleton_explicit_true() -> None:
    """@actor(singleton=True) produces an ActorRef with singleton == True."""

    @actor(singleton=True)
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.singleton is True


def test_singleton_explicit_false() -> None:
    """@actor(singleton=False) produces an ActorRef with singleton == False."""

    @actor(singleton=False)
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.singleton is False


def test_singleton_default_is_false() -> None:
    """Omitting singleton produces an ActorRef with singleton == False."""

    @actor
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.singleton is False


# ── Validation: non-bool singleton ─────────────────────────────────────


def test_singleton_non_bool_raises_type_error() -> None:
    """@actor(singleton='yes') raises TypeError at decoration time."""

    with pytest.raises(TypeError, match="singleton"):

        @actor(singleton="yes")  # type: ignore[arg-type]  # Why: deliberately passing wrong type to test runtime validation.
        async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: only exists to test decoration-time validation; never called.
            pass


# ── Positive: unique_for / unique_states parameters ──────────────────────


def test_unique_for_default_is_none() -> None:
    """@actor() produces an ActorRef with unique_for is None."""

    @actor
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.unique_for is None


def test_unique_states_default() -> None:
    """@actor() produces an ActorRef with the shipped unique_states default.

    The default covers ``succeeded`` - the state that says the work
    already happened, which is the precise condition a ``unique_for``
    window exists to detect - and still excludes the failure states,
    which mean the work did not happen. (The pin asserts
    the narrower three-state default; the window deliberately widened to
    cover success, and the explicit three-state set remains the opt-out.)
    """

    @actor
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.unique_states == ("pending", "scheduled", "running", "succeeded")


def test_unique_for_round_trip() -> None:
    """@actor(unique_for=timedelta(minutes=15)) round-trips to ActorRef.unique_for."""

    @actor(unique_for=timedelta(minutes=15))
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.unique_for == timedelta(minutes=15)


def test_unique_states_custom_round_trip() -> None:
    """@actor(unique_states=('pending',)) round-trips to ActorRef.unique_states."""

    @actor(unique_states=("pending",))
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.unique_states == ("pending",)


@pytest.mark.parametrize(
    ("options", "match"),
    [
        ({"unique_for": timedelta(0)}, "unique_for"),
        ({"unique_for": timedelta(seconds=-1)}, "unique_for"),
        ({"unique_for": 15}, "unique_for"),
        ({"unique_states": ()}, "unique_states"),
        ({"unique_states": "pending"}, "unique_states"),
        ({"unique_states": ["pending"]}, "unique_states"),
        ({"unique_states": ("bogus",)}, "unique_states"),
    ],
    ids=[
        "zero-window",
        "negative-window",
        "non-timedelta-window",
        "empty-states",
        "bare-string-states",
        "list-states",
        "unknown-state",
    ],
)
def test_actor_refuses_invalid_dedup_terms_at_decoration(
    options: dict[str, object], match: str
) -> None:
    with pytest.raises(ValueError, match=match):

        @actor(**options)  # type: ignore[arg-type]  # Why: the parameter is a heterogeneous invalid-value table.
        async def invalid_dedup(payload: SimplePayload) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: only exists to test decoration-time validation; never called.
            pass


# ── Registration warnings ───────────────────────────────────────────


def test_indefinite_no_budget_warning() -> None:
    """kind=indefinite with time_budget=None still produces a valid ActorRef."""

    @actor(retry=RetryPolicy(kind="indefinite", time_budget=None))
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: only exists to test decoration-time validation; never called.
        pass

    assert my_actor.retry.kind == "indefinite"
    assert my_actor.retry.time_budget is None


def test_indefinite_long_budget_warning() -> None:
    """kind=indefinite with time_budget=25h still produces a valid ActorRef."""

    @actor(retry=RetryPolicy(kind="indefinite", time_budget=timedelta(hours=25)))
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: only exists to test decoration-time validation; never called.
        pass

    assert my_actor.retry.kind == "indefinite"
    assert my_actor.retry.time_budget == timedelta(hours=25)


def test_time_budget_ignored_warning() -> None:
    """kind=transient with time_budget still produces a valid ActorRef."""

    @actor(retry=RetryPolicy(kind="transient", time_budget=timedelta(hours=2)))
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: only exists to test decoration-time validation; never called.
        pass

    assert my_actor.retry.kind == "transient"
    assert my_actor.retry.time_budget == timedelta(hours=2)


def test_default_retry_policy_no_warnings() -> None:
    """Negative control: default RetryPolicy() produces a valid ActorRef."""

    @actor
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: only exists to test decoration-time validation; never called.
        pass

    assert my_actor.retry.kind == "transient"
    assert my_actor.retry.max_attempts > 0


# ── Positive: max_pending parameter ─────────────────────────────────────


def test_max_pending_explicit_value() -> None:
    """@actor(max_pending=10) produces an ActorRef with max_pending == 10."""

    @actor(max_pending=10)
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.max_pending == 10


def test_max_pending_default_is_none() -> None:
    """@actor without max_pending produces max_pending is None."""

    @actor
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.max_pending is None


def test_max_pending_none_accepted() -> None:
    """@actor(max_pending=None) produces an ActorRef with max_pending is None."""

    @actor(max_pending=None)
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.max_pending is None


def test_max_pending_zero_accepted() -> None:
    """@actor(max_pending=0) is accepted (never accept any jobs)."""

    @actor(max_pending=0)
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.max_pending == 0


# ── Validation: invalid max_pending ─────────────────────────────────────


def test_max_pending_negative_raises_value_error() -> None:
    """@actor(max_pending=-1) raises ValueError at decoration time."""

    with pytest.raises(ValueError, match="max_pending"):

        @actor(max_pending=-1)
        async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: only exists to test decoration-time validation; never called.
            pass


def test_max_pending_non_int_raises_value_error() -> None:
    """@actor(max_pending='ten') raises ValueError at decoration time (runtime guard)."""

    with pytest.raises(ValueError, match="max_pending"):

        @actor(max_pending="ten")  # type: ignore[arg-type]  # Why: deliberately passing wrong type to test runtime validation.
        async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: only exists to test decoration-time validation; never called.
            pass


def test_max_pending_error_references_handler_qualname() -> None:
    """ValueError raised for invalid max_pending references the handler qualname."""

    with pytest.raises(
        ValueError,
        match=r"actor handler.*max_pending_error_references_handler_qualname.*max_pending",
    ):

        @actor(max_pending=-5)
        async def max_pending_error_qualname(  # pyright: ignore[reportUnusedFunction]  # Why: only exists to test decoration-time validation; never called.
            payload: SimplePayload, *args: object, **kwargs: object
        ) -> None:
            pass


# ── Positive: rate_limits and reservations parameters ─────────────────────


def test_rate_limits_and_reservations_attributes_accessible() -> None:
    """Decorated actor has rate_limits and reservations attributes."""

    @actor
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert hasattr(my_actor, "rate_limits")
    assert hasattr(my_actor, "reservations")


def test_rate_limits_and_reservations_store_plain_string_lists() -> None:
    """@actor(rate_limits=[...], reservations=[...]) stores the plain string lists."""

    @actor(rate_limits=["openai", "vendor_x"], reservations=["gpu_pool"])
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.rate_limits == ["openai", "vendor_x"]
    assert my_actor.reservations == ["gpu_pool"]


def test_rate_limits_and_reservations_default_to_empty_list() -> None:
    """@actor() without rate_limits/reservations defaults to [] for both."""

    @actor
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.rate_limits == []
    assert my_actor.reservations == []


def test_reservations_accepts_mixed_str_and_keyed_reservation_ref() -> None:
    """@actor(reservations=[...]) accepts a mix of plain str names and
    KeyedReservationRef instances, stored unchanged (resolution happens at
    dispatch time, not decoration time)."""
    from datetime import timedelta as _timedelta

    from taskq.ratelimit.refs import KeyedReservationRef

    class _SessionPayload(BaseModel):
        session_id: str

    ref = KeyedReservationRef.typed(
        _SessionPayload,
        base_name="geocode-session",
        key_fn=lambda p: p.session_id,
        slots=3,
        lease=_timedelta(minutes=5),
    )

    @actor(reservations=["geocode-global", ref])
    async def my_actor(payload: SimplePayload, *args: object, **kwargs: object) -> None:
        pass

    assert my_actor.reservations == ["geocode-global", ref]
    assert isinstance(my_actor.reservations[1], KeyedReservationRef)


# ── Tags ──────────────────────────────────────────────────────────────


class TagPayload(BaseModel):
    value: int = 0


@actor(name="tagged_actor", tags=["alpha", "tenant:acme", "alpha", "env:us-east:1"])
async def _tagged_actor(payload: TagPayload) -> None:
    pass


def test_actor_tags_validate_dedup_and_store_an_immutable_tuple() -> None:
    assert _tagged_actor.tags == ("alpha", "tenant:acme", "env:us-east:1")
    assert isinstance(_tagged_actor.tags, tuple)


def test_actor_tags_default_to_empty_tuple() -> None:
    @actor
    async def untagged(payload: TagPayload) -> None:
        pass

    assert untagged.tags == ()


@pytest.mark.parametrize("bare", ["ci", b"ci", bytearray(b"ci")], ids=["str", "bytes", "bytearray"])
def test_actor_tags_refuse_a_bare_string_like_value(bare: object) -> None:
    """A single string is refused, never iterated into one-character tags."""
    with pytest.raises(TypeError, match="sequence of tag strings"):

        @actor(name="bare_tag_value", tags=bare)  # type: ignore[arg-type]  # Why: deliberately passing a bare string-like value to test the runtime rejection.
        async def bare_tag_value(payload: TagPayload) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: only exists to test decoration-time validation; never called.
            pass


@pytest.mark.parametrize(
    ("tags", "error", "match"),
    [
        ([""], ValueError, "tag must not be empty"),
        (["-bad"], ValueError, "invalid tag"),
        (["has space"], ValueError, "invalid tag"),
        (["a" * 256], ValueError, "exceeds 255 characters"),
        ([1], TypeError, "only strings"),
        (["ok", None], TypeError, "only strings"),
    ],
    ids=["empty", "leading-hyphen", "space", "too-long", "int-element", "none-element"],
)
def test_actor_tags_refuse_invalid_entries_at_decoration(
    tags: list[object], error: type[Exception], match: str
) -> None:
    with pytest.raises(error, match=match):

        @actor(name="invalid_tag_entry", tags=tags)  # type: ignore[arg-type]  # Why: the parameter is a heterogeneous invalid-value table.
        async def invalid_tag_entry(payload: TagPayload) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: only exists to test decoration-time validation; never called.
            pass


def test_with_options_tags_keep_and_replace() -> None:
    preserved = _tagged_actor.with_options(queue="other")
    assert preserved.tags == _tagged_actor.tags

    replaced = _tagged_actor.with_options(tags=["beta", "alpha", "beta"])
    assert replaced.tags == ("beta", "alpha")
    assert _tagged_actor.tags == ("alpha", "tenant:acme", "env:us-east:1")


@pytest.mark.parametrize("cleared", [None, (), []], ids=["none", "empty-tuple", "empty-list"])
def test_with_options_tags_clear_to_empty_tuple(cleared: Sequence[str] | None) -> None:
    assert _tagged_actor.with_options(tags=cleared).tags == ()


@pytest.mark.parametrize("bare", ["ci", b"ci", bytearray(b"ci")], ids=["str", "bytes", "bytearray"])
def test_with_options_tags_refuse_a_bare_string_like_value(bare: object) -> None:
    with pytest.raises(TypeError, match="sequence of tag strings"):
        _tagged_actor.with_options(tags=bare)  # type: ignore[arg-type]  # Why: deliberately passing a bare string-like value to test the runtime rejection.


def test_merge_tags_unions_actor_parent_and_call_tags_in_order() -> None:
    """Cross-group duplicates keep the first occurrence across all three sources."""
    merged = merge_tags(
        ("alpha", "tenant:acme"),
        ("tenant:acme", "parent-only"),
        ("call-only", "alpha"),
    )
    assert merged == ("alpha", "tenant:acme", "parent-only", "call-only")


def test_merge_tags_treats_none_and_empty_groups_as_identity() -> None:
    assert merge_tags(None, (), ("alpha",), []) == ("alpha",)
    assert merge_tags() == ()


# ── ActorRef.with_options ────────────────────────────────────────────


class ClonePayload(BaseModel):
    value: int = 0


class CloneResult(BaseModel):
    doubled: int = 0


def _clone_retry_classifier(exception: BaseException, attempt: int) -> None:
    pass


def _clone_on_retry_exhausted(row: JobRow, exception: BaseException) -> None:
    pass


def _clone_on_success(row: JobRow, result: object) -> None:
    pass


def _clone_on_cancel(row: JobRow) -> None:
    pass


def _clone_override_retry_classifier(exception: BaseException, attempt: int) -> None:
    pass


def _clone_override_on_retry_exhausted(row: JobRow, exception: BaseException) -> None:
    pass


def _clone_override_on_success(row: JobRow, result: object) -> None:
    pass


def _clone_override_on_cancel(row: JobRow) -> None:
    pass


@actor(
    name="clone_source",
    queue="clone-source",
    retry=RetryPolicy(max_attempts=9),
    result_ttl=timedelta(hours=1),
    max_concurrent=3,
    max_pending=7,
    metadata={"owner": "team-a"},
    unique_for=timedelta(minutes=5),
    start_to_close=timedelta(seconds=30),
    rate_limits=["api"],
    reservations=["gpu"],
    non_retryable_exceptions=(KeyError,),
    retry_classifier=_clone_retry_classifier,
    on_retry_exhausted=_clone_on_retry_exhausted,
    on_success=_clone_on_success,
    on_cancel=_clone_on_cancel,
    priority=2,
    tags=["alpha", "tenant:acme"],
)
async def _clone_source_actor(payload: ClonePayload) -> CloneResult:
    return CloneResult(doubled=payload.value * 2)


@actor(
    name="clone_isolated",
    queue="clone-source",
    isolate=True,
    non_retryable_exceptions=(KeyError,),
    retry_classifier=_clone_retry_classifier,
    tags=["alpha"],
)
def _clone_isolated_actor(payload: ClonePayload) -> None:
    return None


def test_with_options_zero_args_returns_an_equal_clone() -> None:
    """A no-op clone is a new ref carrying every slot from its parent unchanged.

    Uses a source actor where every overridable option differs from its default
    so dropping any option from ``with_options``'s constructor call fails on
    ``ActorRef.__slots__`` equality rather than matching a silent default.
    """

    @actor(
        name="clone_all_non_default",
        queue="clone-non-default",
        retry=RetryPolicy(max_attempts=9),
        result_ttl=timedelta(hours=1),
        singleton=True,
        max_concurrent=3,
        max_pending=7,
        metadata={"owner": "team-a"},
        capacity_owner="code",
        unique_for=timedelta(minutes=5),
        unique_states=("pending", "running"),
        start_to_close=timedelta(seconds=30),
        rate_limits=["api"],
        reservations=["gpu"],
        non_retryable_exceptions=(KeyError,),
        retry_classifier=_clone_retry_classifier,
        on_retry_exhausted=_clone_on_retry_exhausted,
        on_retry_exhausted_timeout=7.5,
        on_success=_clone_on_success,
        on_success_timeout=6.5,
        on_cancel=_clone_on_cancel,
        on_cancel_timeout=5.5,
        priority=2,
        tags=["alpha", "tenant:acme"],
    )
    async def non_default_actor(payload: ClonePayload) -> CloneResult:
        return CloneResult(doubled=payload.value * 2)

    clone = non_default_actor.with_options()

    assert clone is not non_default_actor
    assert isinstance(clone, ActorRef)
    for slot in ActorRef.__slots__:
        assert getattr(clone, slot) == getattr(non_default_actor, slot), slot


def test_with_options_signature_matches_actor_ref_init_parameters() -> None:
    """Every operational ``ActorRef.__init__`` option is exposed on
    ``with_options()`` as a keyword-only parameter defaulting to ``KEEP``."""
    import inspect

    from taskq.actor import KEEP

    # Handler-derived identity and non-overridable process-isolation mode.
    non_overridable = {
        "self",
        "fn",
        "is_sync",
        "isolate",
        "wants_ctx",
        "dependencies",
        "payload_type",
        "result_adapter",
    }
    init_params = set(inspect.signature(ActorRef.__init__).parameters) - non_overridable
    with_options_sig = inspect.signature(ActorRef.with_options)
    with_options_params = {
        name: param for name, param in with_options_sig.parameters.items() if name != "self"
    }

    assert set(with_options_params) == init_params
    for name, param in with_options_params.items():
        assert param.kind is inspect.Parameter.KEYWORD_ONLY, name
        assert param.default is KEEP, name

    decorator_kw_params = {
        name
        for name, param in inspect.signature(actor).parameters.items()
        if param.kind is inspect.Parameter.KEYWORD_ONLY
    }
    assert set(with_options_params) == decorator_kw_params - {"isolate"}


def test_with_options_preserves_handler_derived_fields_without_reintrospection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The clone reuses the parent's handler identity and adapters verbatim."""

    def introspection_is_forbidden(*args: object, **kwargs: object) -> None:
        raise AssertionError("cloning must not rebuild handler-derived metadata")

    actor_module = importlib.import_module("taskq.actor")
    monkeypatch.setattr(actor_module.inspect, "signature", introspection_is_forbidden)
    monkeypatch.setattr(actor_module, "get_type_hints", introspection_is_forbidden)
    monkeypatch.setattr(actor_module, "TypeAdapter", introspection_is_forbidden)

    clone = _clone_source_actor.with_options(queue="other")

    assert clone.fn is _clone_source_actor.fn
    assert clone.payload_type is _clone_source_actor.payload_type
    assert clone.result_adapter is _clone_source_actor.result_adapter
    assert clone.is_sync is _clone_source_actor.is_sync
    assert clone.wants_ctx is _clone_source_actor.wants_ctx
    assert clone.isolate is _clone_source_actor.isolate
    assert clone.dependencies == _clone_source_actor.dependencies
    assert clone.dependencies is not _clone_source_actor.dependencies


def test_with_options_preserves_context_and_dependency_handler_shape() -> None:
    """A non-trivial handler keeps its context flag and dependency declaration."""

    class Dependency:
        pass

    @actor
    async def contextual(
        payload: ClonePayload,
        ctx: JobContext[ClonePayload],
        *,
        dependency: Dependency,
    ) -> None:
        pass

    clone = contextual.with_options(queue="other")

    assert clone.fn is contextual.fn
    assert clone.wants_ctx is True
    assert clone.dependencies == {"dependency": Dependency}
    assert clone.dependencies is not contextual.dependencies


def test_with_options_overrides_every_operational_option() -> None:
    """The full option matrix is overridable on the clone and leaves the parent alone."""
    retry = RetryPolicy(kind="indefinite", time_budget=timedelta(hours=2))

    clone = _clone_source_actor.with_options(
        name="clone-override",
        queue="clone-override-queue",
        retry=retry,
        result_ttl=timedelta(seconds=60),
        singleton=True,
        max_concurrent=11,
        max_pending=13,
        metadata={"owner": "team-b"},
        capacity_owner="code",
        unique_for=timedelta(minutes=1),
        unique_states=("pending",),
        start_to_close=timedelta(seconds=5),
        rate_limits=["other"],
        reservations=["cpu"],
        non_retryable_exceptions=(ValueError,),
        retry_classifier=_clone_override_retry_classifier,
        on_retry_exhausted=_clone_override_on_retry_exhausted,
        on_retry_exhausted_timeout=1.5,
        on_success=_clone_override_on_success,
        on_success_timeout=2.5,
        on_cancel=_clone_override_on_cancel,
        on_cancel_timeout=3.5,
        priority=7,
        tags=["gamma", "alpha", "gamma"],
    )

    assert clone.name == "clone-override"
    assert clone.queue == "clone-override-queue"
    assert clone.retry == retry
    assert clone.result_ttl == timedelta(seconds=60)
    assert clone.singleton is True
    assert clone.max_concurrent == 11
    assert clone.max_pending == 13
    assert clone.declared_max_pending == 13
    assert clone.metadata == {"owner": "team-b"}
    assert clone.capacity_owner == "code"
    assert clone.unique_for == timedelta(minutes=1)
    assert clone.unique_states == ("pending",)
    assert clone.start_to_close == timedelta(seconds=5)
    assert clone.rate_limits == ["other"]
    assert clone.reservations == ["cpu"]
    assert clone.non_retryable_exceptions == (ValueError,)
    assert clone.retry_classifier is _clone_override_retry_classifier
    assert clone.on_retry_exhausted is _clone_override_on_retry_exhausted
    assert clone.on_retry_exhausted_timeout == 1.5
    assert clone.on_success is _clone_override_on_success
    assert clone.on_success_timeout == 2.5
    assert clone.on_cancel is _clone_override_on_cancel
    assert clone.on_cancel_timeout == 3.5
    assert clone.priority == 7
    assert clone.tags == ("gamma", "alpha")

    assert _clone_source_actor.name == "clone_source"
    assert _clone_source_actor.queue == "clone-source"
    assert _clone_source_actor.max_concurrent == 3
    assert _clone_source_actor.priority == 2
    assert _clone_source_actor.tags == ("alpha", "tenant:acme")
    assert _clone_source_actor.retry_classifier is _clone_retry_classifier
    assert _clone_source_actor.on_retry_exhausted is _clone_on_retry_exhausted
    assert _clone_source_actor.on_success is _clone_on_success
    assert _clone_source_actor.on_cancel is _clone_on_cancel


def test_with_options_clone_feeds_the_enqueue_arguments() -> None:
    """The real enqueue builder reads the clone's overridden options."""
    clone = _clone_source_actor.with_options(
        name="clone-enqueue",
        queue="clone-enqueue-queue",
        retry=RetryPolicy(max_attempts=6),
        result_ttl=timedelta(minutes=30),
        max_pending=5,
        unique_for=timedelta(minutes=2),
        start_to_close=timedelta(seconds=12),
        priority=9,
    )

    args = build_enqueue_args(clone, ClonePayload(value=1))

    assert args.actor == "clone-enqueue"
    assert args.queue == "clone-enqueue-queue"
    assert args.max_attempts == 6
    assert args.result_ttl == timedelta(minutes=30)
    assert args.max_pending == 5
    assert args.unique_for == timedelta(minutes=2)
    assert args.start_to_close == timedelta(seconds=12)
    assert args.priority == 9


def test_with_options_clone_projects_into_the_actor_config_carrier() -> None:
    """The worker's actor-config projection reads the clone's declaration."""
    clone = _clone_source_actor.with_options(
        metadata={"owner": "team-b"}, capacity_owner="code", max_pending=None
    )

    carrier = actor_config_from_ref(clone)

    assert carrier.actor == clone.name
    assert carrier.metadata == {"owner": "team-b"}
    assert carrier.capacity_owner == "code"
    assert carrier.max_concurrent == 3
    assert carrier.max_pending is None
    assert carrier.queue == clone.queue
    assert carrier.result_ttl == timedelta(hours=1).total_seconds()


def test_with_options_none_clears_nullable_options_and_resets_defaults() -> None:
    """``None`` means clear for nullable options and reset for container defaults."""
    clone = _clone_source_actor.with_options(
        name=None,
        retry=None,
        result_ttl=None,
        max_concurrent=None,
        metadata=None,
        unique_for=None,
        start_to_close=None,
        rate_limits=None,
        reservations=None,
        retry_classifier=None,
        on_retry_exhausted=None,
        on_success=None,
        on_cancel=None,
    )

    assert clone.name == _clone_source_actor.fn.__qualname__
    assert clone.retry == RetryPolicy()
    assert clone.retry.max_attempts == 3
    assert _clone_source_actor.retry.max_attempts == 9
    assert clone.result_ttl is None
    assert clone.max_concurrent is None
    assert clone.metadata == {}
    assert clone.unique_for is None
    assert clone.start_to_close is None
    assert clone.rate_limits == []
    assert clone.reservations == []
    assert clone.retry_classifier is None
    assert clone.on_retry_exhausted is None
    assert clone.on_success is None
    assert clone.on_cancel is None


def test_with_options_can_clear_unique_for_while_keeping_unique_states() -> None:
    """Clearing the window on a clone keeps ``unique_states`` valid."""
    clone = _clone_source_actor.with_options(unique_for=None)

    assert clone.unique_for is None
    assert clone.unique_states == _clone_source_actor.unique_states

    states_only = clone.with_options(unique_states=("pending",))
    assert states_only.unique_for is None
    assert states_only.unique_states == ("pending",)


def test_with_options_max_pending_is_tri_state() -> None:
    """Omitted preserves the declaration, ``UNSET`` omits it, ``None`` clears it."""
    preserved = _clone_source_actor.with_options(queue="other")
    assert preserved.declared_max_pending == 7
    assert preserved.max_pending == 7

    unset = _clone_source_actor.with_options(max_pending=UNSET)
    assert isinstance(unset.declared_max_pending, Unset)
    assert unset.max_pending is None

    cleared = _clone_source_actor.with_options(max_pending=None)
    assert cleared.declared_max_pending is None
    assert cleared.max_pending is None

    @actor
    async def undeclared(payload: ClonePayload) -> None:
        pass

    assert isinstance(undeclared.declared_max_pending, Unset)
    inherited = undeclared.with_options(queue="other")
    assert isinstance(inherited.declared_max_pending, Unset)
    assert inherited.max_pending is None


def test_with_options_max_concurrent_is_tri_state() -> None:
    """Omitted preserves the declaration, ``UNSET`` omits it, ``None`` clears it."""
    preserved = _clone_source_actor.with_options(queue="other")
    assert preserved.declared_max_concurrent == 3
    assert preserved.max_concurrent == 3

    unset = _clone_source_actor.with_options(max_concurrent=UNSET)
    assert isinstance(unset.declared_max_concurrent, Unset)
    assert unset.max_concurrent is None

    inherited_unset = unset.with_options(queue="other")
    assert inherited_unset.declared_max_concurrent is UNSET
    assert inherited_unset.max_concurrent is None

    cleared = _clone_source_actor.with_options(max_concurrent=None)
    assert cleared.declared_max_concurrent is None
    assert cleared.max_concurrent is None


def test_with_options_copies_top_level_containers_shallowly() -> None:
    """Clone containers are fresh top-level copies; nested values stay shared."""
    nested: dict[str, object] = {"tags": ["a"]}
    caller_metadata: dict[str, object] = {"nested": nested}
    caller_rate_limits: list[str] = ["api"]
    caller_reservations: list[str] = ["gpu"]

    @actor
    async def container_source(payload: ClonePayload) -> None:
        pass

    clone = container_source.with_options()
    override = container_source.with_options(
        metadata=caller_metadata,
        rate_limits=caller_rate_limits,
        reservations=caller_reservations,
    )

    for field in ("metadata", "rate_limits", "reservations", "dependencies"):
        assert getattr(clone, field) is not getattr(container_source, field), field
        assert getattr(override, field) is not getattr(container_source, field), field

    clone.metadata["owner"] = "clone"
    clone.rate_limits.append("clone")
    clone.reservations.append("clone")
    clone.dependencies["clone"] = object
    assert container_source.metadata == {}
    assert container_source.rate_limits == []
    assert container_source.reservations == []
    assert container_source.dependencies == {}

    override.metadata["owner"] = "clone"
    override.rate_limits.append("clone")
    override.reservations.append("clone")
    assert caller_metadata == {"nested": nested}
    assert caller_rate_limits == ["api"]
    assert caller_reservations == ["gpu"]

    # Documented shallow-copy contract: nested metadata values are shared.
    assert override.metadata["nested"] is nested


def test_empty_or_whitespace_name_is_refused_on_both_surfaces() -> None:
    """An explicit blank name is a refused declaration, never a silent fallback."""
    with pytest.raises(ValueError, match="name must be a non-empty"):

        @actor(name="   ")
        async def blank_name(payload: ClonePayload) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: only exists to test decoration-time validation; never called.
            pass

    with pytest.raises(ValueError, match="name must be a non-empty"):
        _clone_source_actor.with_options(name="")

    with pytest.raises(ValueError, match="name must be a non-empty"):
        _clone_source_actor.with_options(name="\t\n ")


def test_non_blank_name_whitespace_is_preserved_on_both_surfaces() -> None:
    @actor(name=" padded ")
    async def padded_name(payload: ClonePayload) -> None:
        pass

    assert padded_name.name == " padded "
    assert _clone_source_actor.with_options(name=" padded ").name == " padded "


def test_name_btree_bound_is_enforced_on_both_surfaces() -> None:
    at_bound = "n" * 255

    @actor(name=at_bound)
    async def longest_valid_name(payload: ClonePayload) -> None:
        pass

    assert longest_valid_name.name == at_bound
    assert _clone_source_actor.with_options(name=at_bound).name == at_bound

    too_long = "n" * 256
    with pytest.raises(ValueError, match="exceeds 255 characters"):

        @actor(name=too_long)
        async def long_name(payload: ClonePayload) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: only exists to test decoration-time validation; never called.
            pass

    with pytest.raises(ValueError, match="exceeds 255 characters"):
        _clone_source_actor.with_options(name=too_long)


def test_bool_max_concurrent_is_refused_on_both_surfaces() -> None:
    """``bool`` is an ``int`` subclass; ``True``/``False`` must not mean 1/0."""
    with pytest.raises(ValueError, match="max_concurrent"):

        @actor(max_concurrent=True)  # type: ignore[arg-type]  # Why: deliberately passing bool to test the runtime rejection of the int-subclass.
        async def bool_cap(payload: ClonePayload) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: only exists to test decoration-time validation; never called.
            pass

    with pytest.raises(ValueError, match="max_concurrent"):
        _clone_source_actor.with_options(max_concurrent=True)  # type: ignore[arg-type]  # Why: deliberately passing bool to test the runtime rejection of the int-subclass.


def test_bool_max_pending_is_refused_at_decoration() -> None:
    """``bool`` must not pass as a ``max_pending`` of 1/0 either."""
    with pytest.raises(ValueError, match="max_pending"):

        @actor(max_pending=True)  # type: ignore[arg-type]  # Why: deliberately passing bool to test the runtime rejection of the int-subclass.
        async def bool_pending(payload: ClonePayload) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: only exists to test decoration-time validation; never called.
            pass


@pytest.mark.parametrize(
    ("options", "error", "match"),
    [
        ({"max_concurrent": -1}, ValueError, "max_concurrent"),
        ({"max_concurrent": "many"}, ValueError, "max_concurrent"),
        ({"max_pending": True}, ValueError, "max_pending"),
        ({"max_pending": -1}, ValueError, "max_pending"),
        ({"max_pending": "ten"}, ValueError, "max_pending"),
        ({"metadata": {"retention_days": -1}}, ValueError, "retention_days"),
        ({"capacity_owner": "nobody"}, ValueError, "capacity_owner"),
        ({"priority": True}, ValueError, "priority"),
        ({"priority": 32_768}, ValueError, "priority"),
        ({"start_to_close": timedelta(0)}, ValueError, "start_to_close"),
        ({"unique_for": timedelta(0)}, ValueError, "unique_for"),
        ({"unique_for": timedelta(seconds=-1)}, ValueError, "unique_for"),
        ({"unique_for": 15}, ValueError, "unique_for"),
        ({"unique_states": ()}, ValueError, "unique_states"),
        ({"unique_states": "pending"}, ValueError, "unique_states"),
        ({"unique_states": ["pending"]}, ValueError, "unique_states"),
        ({"unique_states": ("bogus",)}, ValueError, "unique_states"),
        ({"singleton": "yes"}, TypeError, "singleton"),
        ({"metadata": "not a dict"}, TypeError, "metadata"),
        ({"queue": "bad queue"}, ValueError, "invalid queue name"),
    ],
)
def test_with_options_validates_the_effective_configuration(
    options: dict[str, object], error: type[Exception], match: str
) -> None:
    with pytest.raises(error, match=match):
        _clone_source_actor.with_options(**options)  # type: ignore[arg-type]  # Why: the parameter is a heterogeneous invalid-value table.


@pytest.mark.parametrize(
    ("retry", "event"),
    [
        (
            RetryPolicy(kind="indefinite", time_budget=None),
            "actor-config-indefinite-no-budget",
        ),
        (
            RetryPolicy(kind="transient", time_budget=timedelta(hours=2)),
            "actor-config-time-budget-ignored",
        ),
        (
            RetryPolicy(kind="indefinite", time_budget=timedelta(hours=25)),
            "actor-config-indefinite-long-budget",
        ),
    ],
    ids=["indefinite-without-budget", "ignored-budget", "long-indefinite-budget"],
)
def test_with_options_emits_retry_warnings_once_with_effective_name_and_queue(
    retry: RetryPolicy, event: str
) -> None:
    """A clone runs each shared retry warning once against its own options."""
    with structlog.testing.capture_logs() as logs:
        clone = _clone_source_actor.with_options(
            name="warned-clone",
            queue="warned-clone-queue",
            retry=retry,
        )

    assert clone.name == "warned-clone"
    assert len(logs) == 1
    assert logs[0]["event"] == event
    assert logs[0]["actor"] == "warned-clone"
    assert logs[0]["queue"] == "warned-clone-queue"


def test_isolated_clone_propagates_isolate_and_overrides_parent_owned_options() -> None:
    """Parent-owned options stay overridable on an isolated clone."""
    clone = _clone_isolated_actor.with_options(
        queue="other",
        retry=RetryPolicy(max_attempts=5),
        priority=1,
        tags=["beta", "alpha"],
        max_concurrent=2,
        max_pending=4,
        metadata={"owner": "team-b"},
        on_cancel=_clone_on_cancel,
    )

    assert clone.isolate is True
    assert clone.queue == "other"
    assert clone.retry.max_attempts == 5
    assert clone.priority == 1
    assert clone.tags == ("beta", "alpha")
    assert clone.max_concurrent == 2
    assert clone.max_pending == 4
    assert clone.metadata == {"owner": "team-b"}
    assert clone.on_cancel is _clone_on_cancel


def test_isolated_clone_allows_unchanged_fingerprinted_values() -> None:
    """Restating the fingerprinted declaration verbatim is not a change."""
    clone = _clone_isolated_actor.with_options(
        name="clone_isolated",
        retry_classifier=_clone_retry_classifier,
        non_retryable_exceptions=(KeyError,),
    )

    assert clone.name == _clone_isolated_actor.name
    assert clone.isolate is True


@pytest.mark.parametrize(
    ("options", "field"),
    [
        ({"name": "renamed-isolated"}, "name"),
        ({"name": None}, "name"),
        ({"retry_classifier": _clone_override_retry_classifier}, "retry_classifier"),
        ({"retry_classifier": None}, "retry_classifier"),
        ({"non_retryable_exceptions": (ValueError,)}, "non_retryable_exceptions"),
        ({"non_retryable_exceptions": ()}, "non_retryable_exceptions"),
    ],
)
def test_isolated_clone_refuses_fingerprinted_declaration_changes(
    options: dict[str, object], field: str
) -> None:
    """A change the child process cannot verify at boot fails fast here."""
    with pytest.raises(ValueError, match=field):
        _clone_isolated_actor.with_options(**options)  # type: ignore[arg-type]  # Why: the parameter is a heterogeneous fingerprinted-field table.
