"""meteorjson-backed JSON helpers.

The library never imports stdlib ``json`` directly. Use ``dumps`` / ``loads``
from this module so behaviour is consistent and the serialization hot path
stays fast.

``loads`` does not revive UUID-like strings into :class:`uuid.UUID` objects.
Type coercion is the responsibility of the consuming Pydantic model
(``model_validate`` coerces strings to ``UUID`` when the field is typed
``UUID``, and keeps them as ``str`` when the field is typed ``str``).
This respects the principle of least surprise: the developer's declared
field type is the source of truth, not the deserializer's guess.
"""

from __future__ import annotations

import json as _stdlib_json  # noqa: TID251  # Why: meteorjson silently keeps the last value on duplicate JSON object keys; stdlib json.loads with object_pairs_hook is the proven parser that rejects duplicate keys without hand-rolling a parser.
from decimal import Decimal
from typing import Any, Final, cast

import meteorjson
from tors import contains_unescaped

from taskq.exceptions import UnencodableValue

__all__ = [
    "NUL_JSONB_ERROR",
    "canonical_jsonb_numbers",
    "check_no_nul_str",
    "decode_result_bytes",
    "dumps",
    "dumps_jsonb_str",
    "dumps_str",
    "embed_encoded",
    "jsonb_values_equal",
    "loads",
    "loads_strict_json_object",
    "normalize_jsonb_value",
    "sanitize_nul_str",
    "sanitize_surrogates",
    "structlog_serializer",
]

# meteorjson renders a NUL codepoint as exactly these six bytes.
_NUL_ESCAPE_BYTES = b"\\u0000"

NUL_JSONB_ERROR: Final[str] = (
    "value contains a NUL character (U+0000), which PostgreSQL cannot "
    "store in a jsonb column; strip control characters before storing"
)
"""The exact message :func:`dumps_jsonb_str` raises for a NUL payload.

Declared once (not per call site) so every path that rejects a NUL, the
dict form here, and the byte-level scan over already-serialized result
bytes in the terminal writes, raises byte-for-byte the same ValueError
and no site can drift behind the wording tests pin.
"""


def _json_fallback(obj: Any) -> Any:
    """Convert types meteorjson can't serialize natively to a JSON-safe form.

    Only reached when *obj* is not a type meteorjson handles (UUID, datetime,
    str, int, float, bool, None, list, dict).  Kept fast-path: the vast
    majority of values never hit this function.
    """
    cls: type[Any] = type(obj)  # pyright: ignore[reportUnknownVariableType]  # Why: obj is Any from meteorjson's default function; type() always returns a valid type object.
    mod = cls.__module__
    name = cls.__qualname__

    # asyncpg protocol-level UUID, raw record access can leak these into
    # structlog event dicts; convert to standard UUID string form.
    if mod.startswith("asyncpg") and "UUID" in name:
        return str(obj)

    # bytes in a log event dict, decode with replacement.
    if isinstance(obj, (bytes, bytearray)):
        return obj.decode("utf-8", errors="replace")

    raise TypeError(f"Type is not JSON serializable: {mod}.{name}")


def dumps(value: Any, /, *, sort_keys: bool = False) -> bytes:
    """Serialize to bytes. Uses meteorjson defaults (UTC datetimes, UUID, etc.).

    Set ``sort_keys`` for canonical comparisons that require recursive
    lexicographic object-key ordering.

    Requires ``str`` dict keys: ``OPT_NON_STR_KEYS`` is deliberately not
    set, so a dict with ``int`` (or other non-``str``) keys raises
    ``TypeError`` instead of being silently coerced to strings. Dropping
    the flag is 1.29-1.73x faster on str-keyed input (its only effect
    there).

    This is a contract for raw (unvalidated) caller dicts ,
    ``jobs.enqueue(metadata={1: ...})``, an actor returning ``{1: ...}``,
    and ``ctx.progress(data={1: ...})`` (whose size check and PG flush
    dump the dict directly): non-str keys raise ``TypeError`` instead of
    silently coercing to ``{"1": ...}``. Pydantic-validated payloads are
    unaffected: ``dict[str, ...]`` model fields REJECT non-str keys at
    validation (they do not coerce), so a payload that reaches
    :class:`~taskq.backend._protocol.EnqueueArgs` through
    ``jobs.enqueue`` already has string keys. Non-str keys are always
    lossy on the wire, JSON objects and PG ``jsonb`` can only carry
    string keys, so failing fast surfaces at the boundary what would
    otherwise surface as a silently rewritten key on read-back. NUL handling
    (``dumps_jsonb_str``) and all other behaviour are unchanged.

    Every ``TypeError`` meteorjson raises here, a lone surrogate, a
    non-``str`` dict key, an object the fallback cannot convert, is
    re-raised as :class:`~taskq.exceptions.UnencodableValue` (a
    ``TypeError`` subclass, so ``except TypeError`` callers and wording
    pins are unaffected). The distinct class is what lets the retry
    classifier fail a deterministic encoding defect non-retryably, and
    what lets the durable-write boundary recognize exactly the family it
    escapes rather than strands.
    """
    try:
        return meteorjson.dumps(
            value,
            default=_json_fallback,
            option=(
                meteorjson.OPT_NAIVE_UTC
                | meteorjson.OPT_UTC_Z
                | (meteorjson.OPT_SORT_KEYS if sort_keys else 0)
            ),
        )
    except TypeError as exc:
        raise UnencodableValue(str(exc)) from exc


def embed_encoded(data: bytes, /) -> meteorjson.Fragment:
    """Wrap :func:`dumps` output so a containing document embeds it verbatim.

    meteorjson emits a nested value exactly as it emits that value at top
    level, so a document built around the embedded bytes is byte-identical
    to one that encodes the original value in place, for the price of a
    copy of the bytes rather than a second walk of the value. The bytes
    must be :func:`dumps` output: meteorjson embeds a fragment unvalidated.
    """
    return meteorjson.Fragment(data)


def dumps_str(value: Any, /, *, sort_keys: bool = False) -> str:
    """Serialize to ``str``. Use only when the consumer demands text (e.g.,
    asyncpg jsonb codec). Prefer :func:`dumps` for everything else."""
    return dumps(value, sort_keys=sort_keys).decode("utf-8")


# The escape-parity byte scan, spelled by tors: contains_unescaped runs in
# Rust over two zero-copy PyBytes borrows with the GIL released. tors is a
# first-party core dependency (same org, azx pbc), so the import is direct:
# one code path, no probe, no fallback. The differential defense over the
# adversarial shapes and a randomized sweep lives in
# tests/test_json_deserialization.py, against an independently spelled
# oracle.


def _encoded_has_nul(data: bytes, /) -> bool:
    """True when *data* (meteorjson output) encodes a real NUL codepoint.

    Delegates to tors's ``contains_unescaped`` (Rust, zero-copy,
    GIL-released), the escape-parity scan: an occurrence of
    :data:`_NUL_ESCAPE_BYTES` is live exactly when the
    immediately-preceding backslash run has even length.
    """
    return contains_unescaped(data, _NUL_ESCAPE_BYTES)


def _canonical_jsonb_number(value: object) -> object:
    """Canonicalize an integral float by its JSON decimal, not its binary value."""
    if isinstance(value, float) and value.is_integer():
        canonical = int(Decimal(dumps_str(value)))
        # The JSON codec accepts signed and unsigned 64-bit integers. Beyond
        # that domain there is no equal integer spelling to canonicalize onto.
        if -(2**63) <= canonical < 2**64:
            return canonical
    return value


def canonical_jsonb_numbers(value: object) -> object:
    """Canonicalize every number in a JSON document as JSONB compares it."""
    if isinstance(value, dict):
        mapping = cast("dict[str, object]", value)
        return {key: canonical_jsonb_numbers(item) for key, item in mapping.items()}
    if isinstance(value, list):
        items = cast("list[object]", value)
        return [canonical_jsonb_numbers(item) for item in items]
    return _canonical_jsonb_number(value)


def jsonb_values_equal(left: object, right: object) -> bool:
    """Compare JSON values with JSONB's type and numeric semantics.

    Python's ``==`` treats ``True == 1``, while JSONB keeps booleans and
    numbers distinct. Numbers compare by their encoded decimal so integral
    floats and integers that JSONB considers equal do not drift merely because
    their Python representations differ.
    """
    if isinstance(left, bool) or isinstance(right, bool):
        return type(left) is type(right) and left == right
    if isinstance(left, dict) and isinstance(right, dict):
        left_mapping = cast("dict[str, object]", left)
        right_mapping = cast("dict[str, object]", right)
        return left_mapping.keys() == right_mapping.keys() and all(
            jsonb_values_equal(left_mapping[key], right_mapping[key]) for key in left_mapping
        )
    if isinstance(left, list) and isinstance(right, list):
        left_items = cast("list[object]", left)
        right_items = cast("list[object]", right)
        return len(left_items) == len(right_items) and all(
            jsonb_values_equal(left_item, right_item)
            for left_item, right_item in zip(left_items, right_items, strict=True)
        )
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        return _canonical_jsonb_number(left) == _canonical_jsonb_number(right)
    return left == right


def normalize_jsonb_value(value: Any, /) -> Any:
    """Round-trip *value* through the JSONB codec, rejecting NULs and unencodable types.

    Returns the plain Python JSON shape a PostgreSQL ``jsonb`` column reads back
    as (for example, tuples become lists and ``UUID``/``datetime`` values become
    strings), so callers comparing declarations against stored ``jsonb`` rows
    share one normalization path.
    """
    return loads(dumps_jsonb_str(value))


def dumps_jsonb_str(value: Any, /) -> str:
    """Serialize for binding to a PostgreSQL ``jsonb`` parameter.

    Identical to :func:`dumps_str`, except a NUL (U+0000) anywhere in the
    value is rejected here rather than by the database.

    ``\\u0000`` is valid JSON and a ``json`` column stores it happily, but
    ``jsonb`` decodes to ``text``, which cannot hold a NUL, so ``jsonb_in``
    fails with SQLSTATE 22P05.  Caller-supplied payloads, metadata and actor
    results reach ``jsonb`` columns after type-and-size validation that says
    nothing about content, so without this guard a single NUL surfaces as an
    ``asyncpg.UntranslatableCharacterError`` raised from deep inside the
    INSERT: opaque to an enqueue caller, and worse on the terminal-write
    path, where ``_TERMINAL_WRITE_INFRA_EXCEPTIONS`` reads any
    ``PostgresError`` as transient infrastructure failure.  The job is then
    never marked failed, it stays ``running`` until the lease sweep reclaims
    it, re-runs, produces the same NUL, and loops, re-executing the actor's
    already-committed side effects each time.  Raising a ``ValueError`` here
    keeps that classification honest: it is a permanent data defect, so the
    normal actor-failure path handles it.

    Refusal, not escape, is this boundary's contract for values no UTF-8
    encoder accepts (a lone surrogate, NUL's mirror defect), exactly as it
    is for NUL itself: the enqueue paths bind caller-supplied
    payloads/metadata/tags through here, and caller input must fail fast
    at the door with the typed :class:`~taskq.exceptions.UnencodableValue`
    rather than be silently rewritten to an escaped form. The escape for
    values the actor already produced, progress state reaching a durable
    write, lives at the consumption sites
    (:func:`sanitize_surrogates`), mirroring how the NUL family splits
    this function (refuse) from :func:`sanitize_nul_str` (escape derived
    text at its bind sites).

    The NUL scan runs on the encoded bytes: :func:`_encoded_has_nul`
    prefilters with a byte-level ``find`` and confirms a hit by backslash
    parity, so neither a decode nor a parse-and-walk of the payload is
    needed to separate a real NUL from the literal text ``\\u0000``.
    """
    data = dumps(value)
    if _encoded_has_nul(data):
        raise ValueError(NUL_JSONB_ERROR)
    return data.decode("utf-8")


def check_no_nul_str(value: str, /, *, what: str = "value") -> None:
    """Raise ``ValueError`` if *value* contains a NUL (U+0000) codepoint.

    For callers binding plain text directly (a ``text`` or ``text[]``
    parameter) rather than transiting jsonb, so :func:`dumps_jsonb_str`
    doesn't apply. PostgreSQL rejects a NUL in a ``text`` value with
    ``CharacterNotInRepertoireError`` (SQLSTATE 22021) -- a
    ``PostgresError`` subclass, exactly like jsonb's
    ``UntranslatableCharacterError`` that :func:`dumps_jsonb_str` guards
    against, and it trips the same ``_TERMINAL_WRITE_INFRA_EXCEPTIONS``
    misclassification: a permanent data defect read as transient infra
    failure, so the job retries forever instead of failing. Raising a
    ``ValueError`` here, before the value ever reaches the pool, keeps
    that classification honest.
    """
    if "\x00" in value:
        raise ValueError(
            f"{what} contains a NUL character (U+0000), which PostgreSQL cannot "
            "store in a text column; strip control characters before storing"
        )


def sanitize_nul_str(value: str, /) -> str:
    """Replace NUL codepoints in *value* with the visible ``\\x00`` escape.

    For text DERIVED from uncontrolled sources, an actor exception's
    message or formatted traceback, where rejecting (as
    :func:`check_no_nul_str` does for caller-supplied values) would strand
    the very work the text describes: the terminal write fails, the job
    never reaches a terminal state, and the crash-reclaim loop re-dispatches
    it into the same exception forever. Replacing keeps the write valid and
    keeps the defect diagnosable: the stored text shows exactly where the
    NUL was.
    """
    return str.replace(value, "\x00", "\\x00")


def sanitize_surrogates(value: Any, /) -> Any:
    """Rewrite unencodable codepoints into their visible backslash-escaped form.

    The object-walking sibling of :func:`sanitize_nul_str`, for values the
    actor already produced (progress state reaching a durable write): a
    lone surrogate, ``"\\udcff"``, exactly what ``os.fsdecode`` of a
    non-UTF-8 filename byte yields, is a legal Python ``str`` that no
    UTF-8 encoder accepts, so no ``text``/``jsonb`` form of it exists.
    Where rejecting (as :func:`dumps_jsonb_str` does for caller-supplied
    values) would strand the very work the value describes, the terminal
    write fails, the job never reaches a terminal state, and the
    crash-reclaim loop re-dispatches it into the same value forever ,
    the escaped form keeps the write valid and the defect diagnosable:
    the stored state shows exactly where the unencodable codepoint was.

    ``str.encode("utf-8", "backslashreplace")`` is the identity for any
    string a UTF-8 encoder already accepts, so the walk is a no-op on
    clean values and callers pay it only on the cold path a
    :func:`dumps` attempt already rejected. Containers are walked; every
    other type passes through unchanged, so a value refused for a
    non-encoding reason (a non-``str`` dict key, over-deep nesting)
    raises again on the retry.
    """
    if isinstance(value, str):
        # Why base ``str`` dispatch: ``str`` subclasses reach this walk (an
        # exception's ``__str__`` may return one), and an overridden
        # ``encode`` would otherwise substitute arbitrary text for the
        # escaped value instead of escaping it.
        return str.encode(value, "utf-8", "backslashreplace").decode("utf-8")
    if isinstance(value, dict):
        return {
            sanitize_surrogates(k): sanitize_surrogates(v)
            for k, v in value.items()  # pyright: ignore[reportUnknownVariableType]  # Why: the parameter is Any by contract (the walk repairs caller-agnostic JSON values), so the comprehension's k/v inherit Unknown; every branch returns the walked shape.
        }
    if isinstance(value, (list, tuple)):
        return [sanitize_surrogates(v) for v in value]  # pyright: ignore[reportUnknownVariableType]  # Why: same Any-contract walk as the dict branch.
    return value


def loads(data: bytes | bytearray | memoryview | str, /) -> Any:
    """Deserialize bytes or text to a Python value.

    Returns plain Python types (str, int, float, bool, None, list, dict).
    UUID-like strings remain ``str``, the consuming Pydantic model's
    ``model_validate`` coerces them to ``UUID`` when the field is typed
    ``UUID``, and keeps them as ``str`` when the field is typed ``str``.
    """
    return meteorjson.loads(data)


def loads_strict_json_object(raw: str, /, *, what: str = "JSON object") -> dict[str, object]:
    """Decode a JSON object string, rejecting duplicate keys and non-standard constants.

    Used at configuration boundaries (environment variables, CLI flags) where
    silently overwriting a duplicate key (``{"a": 1, "a": 2}``) would mask a
    typo or misconfiguration. Rejects empty strings, non-object JSON roots,
    duplicate keys at any object nesting level, and non-RFC-8259 constants
    (``NaN``, ``Infinity``, ``-Infinity``).
    """
    text = raw.strip()
    if not text:
        raise ValueError(f"{what} must be a JSON object (e.g. '{{}}'), got empty string")

    def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"{what} contains duplicate JSON object key {key!r}")
            result[key] = value
        return result

    def _reject_constant(token: str) -> object:
        raise ValueError(f"{what} contains invalid JSON constant {token!r}")

    try:
        parsed: object = _stdlib_json.loads(
            text,
            object_pairs_hook=_reject_duplicate_keys,
            parse_constant=_reject_constant,
        )
    except _stdlib_json.JSONDecodeError as exc:
        raise ValueError(f"{what} must be a valid JSON object: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError(f"{what} must be a JSON object, got {type(parsed).__name__}")
    return parsed  # pyright: ignore[reportUnknownVariableType]  # Why: _reject_duplicate_keys guarantees dict[str, object] for every JSON object node.


def decode_result_bytes(data: bytes, /) -> Any:
    """Decode pre-serialized ``result_bytes`` for storage, rejecting
    undecodable input with the canonical message.

    Both backends' ``result_bytes`` boundaries call this one helper, so a
    bad encoding raises a byte-identical ``ValueError`` on either backend,
    the standard the NUL and empty guards already hold. Bound as text and
    cast server-side, the same bytes would surface as a ``PostgresError``
    the terminal-write classification reads as transient infrastructure,
    looping the job through reclaim on a permanent data defect;
    :func:`dumps` output is always valid JSON, so this fires only for
    direct Backend-protocol callers. The parse also proves the bytes are
    decodable UTF-8 (``meteorjson`` rejects undecodable input with the same
    exception family), so a caller binding ``data.decode("utf-8")``
    afterwards cannot fail there.
    """
    try:
        return loads(data)
    except ValueError as exc:
        raise ValueError(
            "result_bytes must be valid JSON output (taskq._json.dumps); "
            f"the bytes are not decodable JSON ({exc})"
        ) from exc


def structlog_serializer(value: Any, /, **_kwargs: Any) -> str:
    """Serialize to ``str`` for structlog's ``JSONRenderer(serializer=...)``.

    Accepts and ignores ``**_kwargs`` (e.g. ``default``) that structlog passes
    internally; meteorjson handles all types we encounter natively and does
    not use the ``default`` fallback that stdlib ``json`` requires.
    """
    return dumps_str(value)
