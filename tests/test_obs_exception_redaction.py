"""Exception text on spans must not carry row values or credentials.

Spans leave the trust boundary for whatever telemetry backend is configured
(Azure Monitor / Application Insights, an OTLP collector, a vendor SaaS), so
this is an exfiltration surface, not a formatting preference. The dispatch span
called `span.record_exception(exc)` and `set_status(..., str(exc))` with no
redaction, while the same codebase already routes DSNs through `dsn_host()` so
credentials never reach logs -- the span path bypassed that discipline.

The real leak is not DSN passwords, which is what was originally reported.
Verified by execution: asyncpg connection failures carry no credentials. The
actual vector is that `str()` of an asyncpg `PostgresError` appends the
server's `DETAIL:` line, and for a constraint violation that quotes the
offending column values. TaskQ's `idempotency_key`, `identity_key` and
`fairness_key` are all caller-supplied and routinely carry tenant or subject
identifiers.
"""

from __future__ import annotations

import json
import re

import asyncpg
import pytest

from taskq.obs import (
    record_exception_safe,
    render_exception,
    safe_exception_message,
    safe_exception_parts,
    set_exception_message_max_chars,
)


def _unique_violation(detail: str) -> asyncpg.exceptions.UniqueViolationError:
    exc = asyncpg.exceptions.UniqueViolationError(
        'duplicate key value violates unique constraint "jobs_idempotency_key_key"'
    )
    exc.detail = detail
    return exc


class _RecordingSpan:
    """Minimal Span stand-in capturing add_event calls."""

    def __init__(self) -> None:
        self.events: list[tuple[str, dict[str, str]]] = []

    def add_event(self, name: str, attributes: dict[str, str]) -> None:
        self.events.append((name, attributes))


def test_postgres_detail_row_values_are_stripped() -> None:
    exc = _unique_violation("Key (idempotency_key)=(customer-4417-ssn-078051120) already exists.")
    # Precondition: the raw text really does leak, or this test proves nothing.
    assert "078051120" in str(exc)

    safe = safe_exception_message(exc)
    assert "078051120" not in safe
    assert "customer-4417" not in safe
    # The diagnostic part -- a static template naming the constraint -- survives.
    assert "jobs_idempotency_key_key" in safe
    assert "duplicate key value violates unique constraint" in safe


def test_detail_is_stripped_while_hint_survives() -> None:
    exc = asyncpg.exceptions.PostgresError("some failure")
    exc.detail = "Key (identity_key)=(tenant-secret) already exists."
    exc.hint = "hint text"
    safe = safe_exception_message(exc)
    assert "tenant-secret" not in safe
    assert "hint text" in safe


@pytest.mark.parametrize(
    "raw",
    [
        "could not connect to postgresql://taskq:hunter2@db.internal:5432/taskq",
        "redis://default:AZaBcD3f@cache.internal:6380 unreachable",
        "postgres://u:p%40ss@h/db failed",
    ],
)
def test_uri_credentials_are_masked(raw: str) -> None:
    safe = safe_exception_message(Exception(raw))
    for secret in ("hunter2", "AZaBcD3f", "p%40ss"):
        assert secret not in safe
    assert ":***@" in safe
    # Host survives: it is the diagnostic part.
    assert "internal" in safe or "h/db" in safe


@pytest.mark.parametrize(
    "raw",
    [
        "could not connect to postgresql://:hunter2@db.internal:5432/taskq",
        "redis://:AZaBcD3f@cache.internal:6380 unreachable",
    ],
)
def test_uri_credentials_with_empty_username_are_masked(raw: str) -> None:
    # Why a case of its own: `[^\s:/@]+` demanded a username of at least one
    # character, so the `scheme://:pass@` form (what a DSN renders when only a
    # password is set) matched nothing and shipped the password verbatim.
    safe = safe_exception_message(Exception(raw))
    for secret in ("hunter2", "AZaBcD3f"):
        assert secret not in safe
    # The scheme prefix is group 1, so the masked empty-username form still
    # reads `scheme://:***@host` rather than a mangled fragment.
    assert ":***@" in safe
    # Host survives: it is the diagnostic part.
    assert "internal" in safe


@pytest.mark.parametrize(
    "raw",
    [
        "could not connect to postgresql://db.internal:5432/taskq?password=hunter2",
        "postgres://h/db?sslmode=require&password=p%40ss failed",
    ],
)
def test_uri_query_param_password_is_masked(raw: str) -> None:
    # Why: libpq takes the password as a query parameter too, and that
    # spelling has no userinfo for the userinfo mask to bite on, so the value
    # reached the telemetry backend verbatim. Both `?password=` (first
    # parameter) and `&password=` (later parameter) positions are covered.
    safe = safe_exception_message(Exception(raw))
    for secret in ("hunter2", "p%40ss"):
        assert secret not in safe
    # The parameter name survives -- an operator can see which setting carried
    # the credential -- and every non-credential parameter is untouched.
    assert "password=***" in safe
    assert "sslmode=require" in safe or "db.internal" in safe


@pytest.mark.parametrize(
    "raw",
    [
        "could not connect to postgresql://db/jobs?PASSWORD=hunter2",
        "postgresql://db/jobs?PassWord=hunter2",
        "postgres://h/db?sslmode=require&PWD=hunter2 failed",
    ],
)
def test_query_param_password_is_masked_whatever_its_case(raw: str) -> None:
    # Why case matters: libpq connection parameter names are case-insensitive
    # and psql, ORMs and operator-typed DSNs all echo back whatever casing was
    # written, so a mask keyed to one exact spelling misses the same parameter
    # written any other way and ships the value verbatim.
    safe = safe_exception_message(Exception(raw))
    assert "hunter2" not in safe
    assert "***" in safe


@pytest.mark.parametrize(
    "raw",
    [
        "postgresql://db/jobs?sslmode=verify-full&sslpassword=hunter2",
        "postgresql://db/jobs?sslmode=verify-full&SSLPASSWORD=hunter2",
    ],
)
def test_sslpassword_query_param_is_masked(raw: str) -> None:
    # `sslpassword` is libpq's passphrase for the client SSL key: a credential
    # in its own right, and one that a password-family name set spelled out
    # literally is easy to omit.
    safe = safe_exception_message(Exception(raw))
    assert "hunter2" not in safe
    # sslmode is not a credential and stays intact, so the message keeps
    # saying which TLS posture the failed connection was using.
    assert "sslmode=verify-full" in safe


@pytest.mark.parametrize(
    "raw",
    [
        "host=db port=5432 dbname=jobs user=app password=hunter2",
        "host=db user=app PASSWORD=hunter2",
        "host=db user=app sslpassword=hunter2",
    ],
)
def test_libpq_keyword_value_dsn_password_is_masked(raw: str) -> None:
    # The libpq keyword/value conninfo form carries no `://` and no `?`/`&`,
    # so neither URI mask can bite on it, yet it is a routine shape: it is
    # what a constructed conninfo string and psycopg's own connection errors
    # render into the message text.
    safe = safe_exception_message(Exception(raw))
    assert "hunter2" not in safe
    # Structural, non-secret keywords survive so the message stays diagnostic.
    assert "host=db" in safe
    assert "user=app" in safe


@pytest.mark.parametrize(
    ("raw", "leaked"),
    [
        ("host=db user=app password='hun ter2'", "ter2"),
        # libpq quoting honours \' and \\ escapes inside the quotes.
        (r"host=db user=app password='it\'s secret'", "secret"),
        ("host=db user=app PASSWORD='hun ter2'", "ter2"),
    ],
    ids=["quoted-with-space", "escaped-quote-inside", "quoted-uppercase-name"],
)
def test_libpq_quoted_password_value_is_masked(raw: str, leaked: str) -> None:
    """libpq single-quotes a value that carries spaces (``password='a b'``).

    A value class that stops at whitespace masks ``'hun`` and ships
    ``ter2'`` - most of the credential verbatim. The mask must consume the
    whole quoted value instead, escapes (``\\'``, ``\\\\``) included.
    """
    safe = safe_exception_message(Exception(raw))
    assert leaked not in safe
    assert "password=***" in safe.lower()
    # Structural, non-secret keywords survive so the message stays diagnostic.
    assert "host=db" in safe
    assert "user=app" in safe


def test_query_param_password_containing_at_sign_is_fully_masked() -> None:
    # A password may legally contain an unencoded `@`. If the masked value
    # class treats `@` as a boundary it stops early and the tail of the secret
    # rides along after the `***`, which is a partial credential disclosure
    # and enough to shorten a brute force considerably.
    safe = safe_exception_message(Exception("postgresql://db/jobs?password=hun@ter2"))
    assert "hun@ter2" not in safe
    assert "ter2" not in safe
    assert "password=***" in safe


@pytest.mark.parametrize(
    "raw",
    [
        "postgresql://app:hunter2@db:5432/jobs",
        "postgresql://:hunter2@db:5432/jobs",
        "redis://:hunter2@cache:6379/0",
        "postgresql://db/jobs?password=hunter2",
        "postgresql://db/jobs?PASSWORD=hunter2",
        "postgresql://db/jobs?sslmode=verify-full&sslpassword=hunter2",
        "host=db port=5432 dbname=jobs user=app password=hunter2",
    ],
)
def test_no_connection_string_shape_ships_a_plaintext_password(raw: str) -> None:
    """Every connection-string spelling TaskQ can meet must mask its secret.

    The credential mask runs unconditionally, outside the redaction toggle,
    because this text is what reaches log lines and OTel span attributes --
    it leaves the trust boundary whatever the toggle is set to. A shape the
    mask does not recognise is therefore a silent credential disclosure to
    whatever telemetry backend is configured.
    """
    import taskq.obs._redact_exc as redact_mod

    assert "hunter2" not in safe_exception_message(Exception(raw))

    # And with redaction relaxed: the toggle exists so an operator can get row
    # values back while debugging, and the debugging case that wants a row
    # value never wants a password. Masking that the toggle can switch off is
    # not a credential guarantee at all.
    redact_mod.set_exception_redaction_enabled(False)
    try:
        assert "hunter2" not in safe_exception_message(Exception(raw))
    finally:
        redact_mod.set_exception_redaction_enabled(True)


def test_uri_with_userinfo_and_query_param_password_masks_both() -> None:
    # Why the exact shape: a DSN can carry both spellings at once and the two
    # masks run in sequence, so this pins the ordering -- each fires exactly
    # once and neither corrupts the other's already-masked output.
    raw = "postgresql://taskq:hunter2@db.internal:5432/taskq?password=Zaq12edx"
    safe = safe_exception_message(Exception(raw))
    assert "hunter2" not in safe
    assert "Zaq12edx" not in safe
    assert safe == "postgresql://taskq:***@db.internal:5432/taskq?password=***"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (
            "postgresql://user:p@ss@host/db",
            "postgresql://user:***@host/db",
        ),
        (
            "postgresql://user:p@ss@host/path/@segment?email=a@b#frag@1",
            "postgresql://user:***@host/path/@segment?email=a@b#frag@1",
        ),
        (
            "https://user:secret@host/users/@alice?ref=x@y#section@2",
            "https://user:***@host/users/@alice?ref=x@y#section@2",
        ),
    ],
    ids=["at-in-password", "at-in-password-and-components", "at-in-path-query-fragment"],
)
def test_uri_userinfo_masks_to_last_at_in_authority_and_preserves_later_at(
    raw: str, expected: str
) -> None:
    """RFC 3986 userinfo splits at the last ``@`` within the authority
    component, so unencoded ``@`` characters inside a password are masked
    whole while ``@`` characters in path, query, and fragment survive."""
    safe = safe_exception_message(Exception(raw))
    assert "p@ss" not in safe
    assert "secret" not in safe
    assert safe == expected


def test_email_shaped_uri_username_masks_the_password_and_keeps_the_role() -> None:
    """An Azure Postgres DSN names the role as ``user@servername``, which puts
    an extra ``@`` inside the userinfo. The mask must still claim the password
    and keep the role, because that role is what tells an operator which
    credential failed."""
    safe = safe_exception_message(
        Exception("connection failed: postgresql://alice@contoso.com:s3cr3t@db.internal/taskq")
    )

    assert "s3cr3t" not in safe
    assert safe == "connection failed: postgresql://alice@contoso.com:***@db.internal/taskq"


def test_escaped_detail_run_cannot_swallow_the_userinfo_password() -> None:
    """A repr-flattened DETAIL run inside a URI password must not leak it.

    The canonical chain drops the DETAIL run through the ``@host`` the
    userinfo rule anchors on, leaving ``pg://u:p`` -- the password intact and
    the host gone. ``uri_userinfo`` therefore runs ahead of the DETAIL drop,
    and its fail-closed escaped-``DETAIL:`` boundary stops the mask at the
    marker instead of spanning it: the password AND the run are both gone.
    """
    from taskq.obs._redact_exc import mask_credentials

    assert mask_credentials("pg://u:p\\nDETAIL:x@h')") == "pg://u:***')"

    # Orthogonality: with the DETAIL drop switched off the marker and its run
    # survive verbatim, and the password is still masked.
    import taskq.obs._redact_exc as redact_mod

    redact_mod.set_exception_redaction_enabled(False)
    try:
        assert mask_credentials("pg://u:p\\nDETAIL:x@h')") == "pg://u:***\\nDETAIL:x@h')"
    finally:
        redact_mod.set_exception_redaction_enabled(True)


def test_pathless_host_port_glued_to_an_escaped_detail_run_masks_the_port() -> None:
    """The fail-closed tradeoff of the shared escaped-``DETAIL:`` boundary.

    A pathless ``host:port`` immediately before the marker is syntactically
    indistinguishable from ``user:password``, so the port is masked. Any
    authority terminator before the marker (``/``, ``?``, ``#``, whitespace)
    ends the authority scan and keeps the host and port verbatim.
    """
    from taskq.obs._redact_exc import mask_credentials

    assert (
        mask_credentials("https://example.com:8080\\nDETAIL:connection refused')")
        == "https://example.com:***')"
    )
    assert (
        mask_credentials("https://example.com:8080/api\\nDETAIL:connection refused')")
        == "https://example.com:8080/api')"
    )


def test_nested_credentials_reach_the_fixed_point_in_one_call() -> None:
    """A DSN whose password run contains its own query parameter is masked in
    one call, and reapplying the mask is the identity: ``scrub_log_text``
    iterates to its own fixed point, so no caller has to re-scrub."""
    from taskq.obs._redact_exc import mask_credentials

    masked = mask_credentials("x://u:p&pwd=a/b&x@h")
    assert masked == "x://u:***@h"
    assert mask_credentials(masked) == masked
    # RFC 3986 authority terminators end the userinfo scan, so a
    # ``user:pass@``-shaped query value is a query, not userinfo, and rides.
    assert mask_credentials("http://a?b:c@d") == "http://a?b:c@d"


def test_query_parameter_inside_username_segment_masks_only_the_query_parameter() -> None:
    """Documented limit: when a query parameter sits before ``:`` inside a
    username-like authority segment (``x://u&pwd=a/b&:pw@h``), the query rule
    masks ``pwd=a/b`` and ``uri_userinfo`` leaves the remaining authority
    untouched rather than accepting query delimiters as a username."""
    from taskq.obs._redact_exc import mask_credentials

    masked = mask_credentials("x://u&pwd=a/b&:pw@h")
    assert masked == "x://u&pwd=***&:pw@h"
    assert mask_credentials(masked) == masked


def test_timestamped_delimiters_and_email_addresses_survive_credential_masking() -> None:
    """A ``key=value`` diagnostic whose values carry ``:`` and ``@`` stays
    intact: only credential-NAMED parameters are masked.

    The regression this pins: a log rule that treats a ``;``-delimited value
    run as one credential swallowed the whole tail, so
    ``ts=10:00:00;email=ada@example.test`` came out as
    ``ts=10:***@example.test`` and the diagnostic lost both the timestamp and
    the recipient the operator needed.
    """
    from taskq.obs._redact_exc import mask_credentials

    diagnostic = "url=https://example.test;ts=10:00:00;email=ada@example.test"

    assert mask_credentials(diagnostic) == diagnostic


def test_message_is_length_bounded_and_reports_what_it_dropped() -> None:
    """A bounded message says how much was cut, so the bound is actionable.

    Why the remainder count matters: a bare truncation marker leaves an
    operator unable to tell whether raising the bound would reveal anything,
    which is how a diagnostic gets quietly lost. Mirrors the admin UI's
    ``_truncate_traceback``.
    """
    safe = safe_exception_message(Exception("x" * 5000))
    assert safe.endswith("... (3000 more characters)")
    assert len(safe) <= 2000 + len("... (3000 more characters)")


def test_message_bound_is_configurable() -> None:
    """An actor that formats large context into its message can raise the bound."""
    try:
        set_exception_message_max_chars(4000)
        safe = safe_exception_message(Exception("x" * 5000))
        assert safe.endswith("... (1000 more characters)")
    finally:
        set_exception_message_max_chars(2000)


def test_message_bound_accounts_for_nul_escape_expansion() -> None:
    """The retained prefix is bounded after the NUL escape applied by durable
    and log surfaces, so expansion cannot push the message past the limit and
    leave a later column cap to cut it without the remainder marker."""
    from taskq._json import sanitize_nul_str

    try:
        set_exception_message_max_chars(100)
        raw = "\x00" * 80
        safe = safe_exception_message(RuntimeError(raw))
        prefix, marker = safe.split("... (", 1)
        assert len(sanitize_nul_str(prefix)) <= 100
        assert marker == f"{80 - len(prefix)} more characters)"

        rendered = render_exception(RuntimeError(raw))
        escaped = str(rendered.message.nul_escaped())
        escaped_prefix = escaped.split("... (", 1)[0]
        assert len(escaped_prefix) <= 100
        assert escaped.endswith(f"... ({80 - len(prefix)} more characters)")
    finally:
        set_exception_message_max_chars(2000)


def test_short_messages_are_untouched() -> None:
    assert safe_exception_message(Exception("boom")) == "boom"


def test_record_exception_safe_emits_a_redacted_exception_event() -> None:
    exc = _unique_violation("Key (fairness_key)=(acme-corp-tenant-99) already exists.")
    span = _RecordingSpan()
    record_exception_safe(span, exc)  # type: ignore[arg-type]  # Why: structural stand-in for opentelemetry Span.

    assert len(span.events) == 1
    name, attrs = span.events[0]
    # Keeps the semantic-convention shape so backends still render it.
    assert name == "exception"
    assert attrs["exception.type"] == "UniqueViolationError"
    assert set(attrs) == {"exception.type", "exception.message", "exception.stacktrace"}
    for value in attrs.values():
        assert "acme-corp-tenant-99" not in value


def test_safe_exception_parts_uses_traceback_from_explicit_exc_info_triple() -> None:
    """An explicit stdlib ``exc_info`` triple keeps its own traceback even
    when the exception object no longer carries one."""
    try:
        raise RuntimeError("saved failure")
    except RuntimeError as exc:
        traceback = exc.__traceback__
        exc.__traceback__ = None
        parts = safe_exception_parts((RuntimeError, exc, traceback))

    assert parts is not None
    assert "Traceback (most recent call last)" in parts["exception.stacktrace"]
    assert (
        "test_safe_exception_parts_uses_traceback_from_explicit_exc_info_triple"
        in parts["exception.stacktrace"]
    )
    assert parts["exception.message"] == "saved failure"


def test_stacktrace_is_redacted_including_chained_causes() -> None:
    """A traceback's last line is the exception repr, so DETAIL reappears
    there; chained causes render their own messages too."""
    # Built indirectly so the secrets do not appear in a source line that the
    # traceback itself quotes -- otherwise the test would be asserting against
    # its own source rather than against the exception messages.
    inner_exc = _unique_violation("Key (identity_key)=(" + "subject-31337" + ") already exists.")
    outer_msg = "wrapping postgresql://u:" + "s3cret" + "@h/db"
    try:
        try:
            raise inner_exc
        except asyncpg.exceptions.UniqueViolationError as inner:
            raise RuntimeError(outer_msg) from inner
    except RuntimeError as outer:
        span = _RecordingSpan()
        record_exception_safe(span, outer)  # type: ignore[arg-type]  # Why: structural stand-in for opentelemetry Span.

    _, attrs = span.events[0]
    trace = attrs["exception.stacktrace"]
    assert "subject-31337" not in trace
    assert "s3cret" not in trace
    # Still a usable traceback.
    assert "RuntimeError" in trace
    assert "UniqueViolationError" in trace


def test_stacktrace_is_redacted_inside_an_exception_group() -> None:
    """``traceback.format_exception`` prefixes every line of a sub-exception
    inside an ``ExceptionGroup`` with a ``| `` marker, which a line-anchored
    ``^DETAIL:`` pattern does not see through -- the row value must still be
    dropped once that marker is stripped away."""
    inner_exc = _unique_violation(
        "Key (idempotency_key)=(" + "customer-90210" + ") already exists."
    )
    try:
        try:
            raise inner_exc
        except asyncpg.exceptions.UniqueViolationError as inner:
            raise ExceptionGroup("group", [inner]) from None
    except ExceptionGroup as group:
        span = _RecordingSpan()
        record_exception_safe(span, group)  # type: ignore[arg-type]  # Why: structural stand-in for opentelemetry Span.

    _, attrs = span.events[0]
    trace = attrs["exception.stacktrace"]
    assert "customer-90210" not in trace
    # Still a usable traceback.
    assert "ExceptionGroup" in trace
    assert "UniqueViolationError" in trace


def test_stacktrace_is_redacted_inside_a_nested_exception_group() -> None:
    """A group inside a group deepens the ``| `` prefix (more leading
    whitespace, repeated markers); the scrub must not be anchored to a
    single prefix depth."""
    inner_exc = _unique_violation("Key (identity_key)=(" + "tenant-55512" + ") already exists.")
    try:
        try:
            try:
                raise inner_exc
            except asyncpg.exceptions.UniqueViolationError as inner:
                raise ExceptionGroup("inner-group", [inner]) from None
        except ExceptionGroup as inner_group:
            raise ExceptionGroup("outer-group", [inner_group]) from None
    except ExceptionGroup as outer_group:
        span = _RecordingSpan()
        record_exception_safe(span, outer_group)  # type: ignore[arg-type]  # Why: structural stand-in for opentelemetry Span.

    _, attrs = span.events[0]
    trace = attrs["exception.stacktrace"]
    assert "tenant-55512" not in trace
    assert "ExceptionGroup" in trace
    assert "UniqueViolationError" in trace


def test_stacktrace_is_redacted_under_except_star() -> None:
    """``except*`` is the idiomatic way TaskQ's own ``TaskGroup`` siblings
    catch ExceptionGroup; confirm the scrub holds on the exception it binds,
    not only on a group constructed and caught with plain ``except``."""
    inner_exc = _unique_violation("Key (fairness_key)=(" + "acme-77821" + ") already exists.")
    try:
        try:
            raise inner_exc
        except asyncpg.exceptions.UniqueViolationError as inner:
            raise ExceptionGroup("group", [inner]) from None
    except* asyncpg.exceptions.UniqueViolationError as caught:
        span = _RecordingSpan()
        record_exception_safe(span, caught)  # type: ignore[arg-type]  # Why: structural stand-in for opentelemetry Span.

    _, attrs = span.events[0]
    trace = attrs["exception.stacktrace"]
    assert "acme-77821" not in trace
    assert "UniqueViolationError" in trace


# ── cron auto-disable span event: same redaction contract ──────────


async def test_cron_auto_disabled_event_omits_row_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``cron.auto_disabled`` must carry the redacted message, not ``str(exc)``.

    The auto-disable branch already calls ``set_status(..., safe_exception_message(exc))``
    - this pins the ``add_event`` attribute to the same contract. Drives the
    real ``tick_cron`` error path to the 3-strike auto-disable with a backend
    whose batched enqueue fails with a DETAIL-carrying asyncpg
    ``UniqueViolationError``: the recurring-caller-key leak vector, shipped
    to the telemetry backend on every tick until disable fires.
    """
    from datetime import UTC, datetime

    from taskq._ids import new_uuid
    from taskq.backend._protocol import EnqueueArgs, JobRow
    from taskq.testing.clock import FakeClock
    from taskq.testing.in_memory import InMemoryBackend
    from taskq.testing.otel import setup_tracer
    from taskq.worker.cron_loop import tick_cron

    from ._cron_helpers import FakeCronConn as _FakeCronConn
    from ._cron_helpers import cron_settings as _cron_settings
    from ._cron_helpers import make_actor_config_row as _make_actor_config_row
    from ._cron_helpers import make_schedule_row as _make_schedule_row

    canary = "tenant-99-subject-31337"
    exc = _unique_violation(f"Key (identity_key)=({canary}) already exists.")
    # Precondition: the raw text really does leak, or this test proves nothing.
    assert canary in str(exc)

    class _EnqueueFailsBackend(InMemoryBackend):
        """Real in-memory backend whose batched enqueue fails like a live
        PG would."""

        async def enqueue_batch(
            self,
            args_list: list[EnqueueArgs],
            *,
            connection: object = None,
            enforce_max_pending: bool = True,
        ) -> list[JobRow]:
            raise exc

    _, exporter = setup_tracer(monkeypatch)
    backend = _EnqueueFailsBackend(clock=FakeClock(datetime(2025, 1, 1, 10, 5, 0, tzinfo=UTC)))

    for i in range(3):
        conn = _FakeCronConn(
            schedule_rows=[
                _make_schedule_row(
                    actor="leaky_actor",
                    consecutive_failures=i,
                    next_fire_at=datetime(2025, 1, 1, 10, 0, 0, tzinfo=UTC),
                )
            ],
            actor_config_rows=[_make_actor_config_row(actor="leaky_actor")],
            disabled_count=1,
        )
        async with conn.transaction():
            await tick_cron(conn, _cron_settings(), backend, "taskq", new_uuid())

    auto_disabled = [
        ev
        for span in exporter.spans_named("cron fire")
        for ev in span.events
        if ev.name == "cron.auto_disabled"
    ]
    assert len(auto_disabled) == 1
    attrs = dict(auto_disabled[0].attributes or {})
    # Subscript, not .get(default): production unconditionally sets this
    # attribute, and a defaulting read would pass vacuously if it ever
    # stopped (the baaec0 doctrine for contracted keys).
    last_error = attrs["last_error"]
    assert isinstance(last_error, str)
    assert canary not in last_error
    # The diagnostic template - the part that is not row data - survives.
    assert "duplicate key value violates unique constraint" in last_error


# ── repr()-flattened detail lines ───────────────────────────────────


def test_repr_flattened_detail_line_is_scrubbed_but_hint_survives() -> None:
    """``repr()`` flattens the newline before DETAIL into the literal
    two characters ``\\n``, which the line-anchored scrub cannot see - and
    ``error=repr(exc)`` is the majority log idiom (59 sites vs 33 ``str``).

    asyncpg's own ``__repr__`` renders only the primary message, so the
    leak shape is a relayed PG error: a plain exception whose message is
    the rendered PG text.

    HINT is asserted to SURVIVE here: it is Postgres's suggested fix, it
    quotes no row value, and scrubbing it was pure diagnostic loss. Only
    DETAIL is value-bearing.
    """
    from taskq.obs._redact_exc import scrub_exception_field

    exc = asyncpg.exceptions.PostgresError("some failure")
    exc.detail = "Key (identity_key)=(" + "subject-424242" + ") already exists."
    exc.hint = "try another identity_key"
    relayed = RuntimeError(str(exc))
    # Precondition: the flattened form really does leak, or this test proves nothing.
    assert "subject-424242" in repr(relayed)
    assert "try another" in repr(relayed)

    safe = scrub_exception_field("error", repr(relayed))
    assert isinstance(safe, str)  # Why: narrows the object return for the membership asserts.

    assert "subject-424242" not in safe
    # Sensible single-line shape: the class, the primary template and the hint
    # survive, and the repr's closing quote is kept rather than amputated.
    assert safe == "RuntimeError('some failure\\nHINT:  try another identity_key')"


def test_repr_flattened_detail_inside_an_exception_group_is_scrubbed() -> None:
    """A repr()-flattened ExceptionGroup still loses the DETAIL.

    repr() of a group closes the sub-exception's message with a RUN of
    closers - ``')])``: the exception's own ``')``, then the group's ``]``
    and ``)`` - so a scrub terminator that admits only a lone ``')`` at
    end-of-line never matches, and the row value ships verbatim.
    """
    from taskq.obs._redact_exc import scrub_exception_field

    secret = "subject-31337"
    group = ExceptionGroup(
        "group",
        [
            RuntimeError(
                "some failure\nDETAIL:  Key (identity_key)=(" + secret + ") already exists."
            )
        ],
    )
    flattened = repr(group)
    # Precondition: the flattened form really does leak, or this test proves nothing.
    assert secret in flattened

    safe = scrub_exception_field("error", flattened)
    assert isinstance(safe, str)  # Why: narrows the object return for the membership asserts.

    # Exact shape: the group structure and primary message survive, the closers
    # are kept, and only the detail payload is gone.
    assert safe == "ExceptionGroup('group', [RuntimeError('some failure')])"


def test_repr_flattened_detail_inside_a_nested_exception_group_is_scrubbed() -> None:
    """Each nesting level adds a ``])`` to the repr's closing run; the scrub
    must not be anchored to one fixed run length."""
    from taskq.obs._redact_exc import scrub_exception_field

    secret = "tenant-55512"
    group = ExceptionGroup(
        "outer",
        [
            ExceptionGroup(
                "inner",
                [
                    RuntimeError(
                        "some failure\nDETAIL:  Key (identity_key)=(" + secret + ") exists."
                    )
                ],
            )
        ],
    )
    flattened = repr(group)
    # Precondition: the flattened form really does leak, or this test proves nothing.
    assert secret in flattened

    safe = scrub_exception_field("error", flattened)
    assert isinstance(safe, str)  # Why: narrows the object return for the membership asserts.

    assert (
        safe == "ExceptionGroup('outer', [ExceptionGroup('inner', [RuntimeError('some failure')])])"
    )


def test_repr_flattened_detail_without_a_safe_terminator_is_scrubbed_anyway() -> None:
    """A DETAIL whose tail matches no safe delimiter is scrubbed through end
    of line rather than shipped: a redaction miss must delete more text,
    never less of the secret."""
    from taskq.obs._redact_exc import scrub_exception_field

    secret = "subject-31337"
    # Unterminated repr: no closing quote and no further escaped newline, so
    # neither precise terminator can fire.
    flattened = "RuntimeError('some failure\\nDETAIL:  Key (identity_key)=(" + secret

    safe = scrub_exception_field("error", flattened)
    assert isinstance(safe, str)  # Why: narrows the object return for the membership asserts.

    assert safe == "RuntimeError('some failure"


def test_scrub_preserves_non_detail_escaped_newlines() -> None:
    """Only DETAIL-shaped escaped lines are scrubbed - a
    repr whose message merely spans lines keeps every line."""
    from taskq.obs._redact_exc import scrub_exception_field

    safe = scrub_exception_field("error", repr(ValueError("line one\nline two")))
    assert isinstance(safe, str)  # Why: narrows the object return for the membership asserts.

    assert "line one" in safe
    assert "line two" in safe
    assert "DETAIL" not in safe


# ── exact outputs from the tors rule pipeline ───────────────────────────


@pytest.mark.parametrize(
    ("label", "raw", "expected"),
    [
        (
            "pg-detail",
            'duplicate key value violates unique constraint "jobs_pkey"\n'
            "DETAIL: Key (idempotency_key)=(tenant-4417-ssn) already exists.",
            'duplicate key value violates unique constraint "jobs_pkey"\n',
        ),
        (
            "pg-detail-leading-ws",
            "error:\n  DETAIL: Key (k)=(v) exists.\nHINT: check",
            "error:\n\nHINT: check",
        ),
        (
            "pg-detail-repr-escaped",
            "UniqueViolationError('duplicate key...\\nDETAIL: Key (k)=(secret-row-value) already exists.')",
            "UniqueViolationError('duplicate key...')",
        ),
        (
            "uri-userinfo",
            "could not connect to postgresql://taskq:hunter2@db.internal:5432/taskq",
            "could not connect to postgresql://taskq:***@db.internal:5432/taskq",
        ),
        (
            "uri-empty-user",
            "redis://:AZaBcD3f@cache.internal:6380 unreachable",
            "redis://:***@cache.internal:6380 unreachable",
        ),
        (
            "uri-query-param",
            "could not connect to postgresql://db.internal:5432/taskq?password=hunter2",
            "could not connect to postgresql://db.internal:5432/taskq?password=***",
        ),
        (
            # No "://" anywhere: ``uri_query_creds_extended`` must still fire.
            "uri-query-param-no-scheme",
            "db.internal:5432/taskq?password=hunter2 failed",
            "db.internal:5432/taskq?password=*** failed",
        ),
        (
            "uri-both-shapes",
            "scheme://user:SECRET@host/db?password=OTHER",
            "scheme://user:***@host/db?password=***",
        ),
        ("pwd-param-partial", "cpwd=x and &pwd=y", "cpwd=x and &pwd=***"),
        ("detail-lowercase-not-matched", "detail: not-a-match", "detail: not-a-match"),
        (
            "clean",
            "plain failure: connection refused after 3 attempts",
            "plain failure: connection refused after 3 attempts",
        ),
        ("unicode", "échec: ünïcödé ✨ message", "échec: ünïcödé ✨ message"),
        ("empty", "", ""),
        ("newline-no-detail", "line one\nline two", "line one\nline two"),
        ("path-colon-slash-no-uri", "path:/not/a/uri and a:b", "path:/not/a/uri and a:b"),
    ],
)
def test_scrub_text_outputs_byte_identical(label: str, raw: str, expected: str) -> None:
    """Exact scrub outputs for each selected rule and the clean-text paths."""
    from taskq.obs._redact_exc import _scrub_text

    assert _scrub_text(raw) == expected, label


_AWS_SECRET_KEY_SPELLINGS = [
    "aws_secret_access_key",
    "secret_access_key",
    "awsSecretAccessKey",
    "SecretAccessKey",
    "aws-secret-access-key",
]


@pytest.mark.parametrize(
    ("raw", "secret"),
    [
        ("password=hunter2\\nDETAIL: junk\\nret", "hunter2"),
        ("pg://u:s3cret\\nDETAIL: junk\\nret@h", "s3cret"),
        ("Authorization: Bearer abc12345\\nDETAIL: junk\\ndef", "abc12345"),
        ("X-API-Key: xyz67890\\nDETAIL: junk\\ndef", "xyz67890"),
        ("aws_secret_access_key=AWSSECRET55\\nDETAIL: junk\\nret", "AWSSECRET55"),
        ("SecretAccessKey: AWSSECRET66\\nDETAIL: junk\\nret", "AWSSECRET66"),
        ("password=hunter2\nDETAIL: junk\nret", "hunter2"),
        ("Authorization: Bearer abc12345\nDETAIL: junk\ndef", "abc12345"),
        ("aws_secret_access_key=AWSSECRET55\nDETAIL: junk\nret", "AWSSECRET55"),
    ],
    ids=[
        "password-repr",
        "pg-uri-repr",
        "authorization-repr",
        "api-key-repr",
        "aws-snake-repr",
        "aws-pascal-repr",
        "password-line",
        "authorization-line",
        "aws-snake-line",
    ],
)
def test_telemetry_and_durable_surfaces_redact_credentials_and_split_detail(
    raw: str, secret: str
) -> None:
    """The durable and telemetry tracebacks need different DETAIL retention,
    but telemetry must still mask every credential and drop the DETAIL payload on
    both real and repr-flattened lines. Assertions stay on public surfaces so a
    pipeline refactor cannot drift the observable redaction contract."""
    from taskq.obs._redact_exc import mask_credentials, mask_credentials_only

    telemetry = mask_credentials(raw)
    assert secret not in telemetry
    assert "junk" not in telemetry

    durable = mask_credentials_only(raw)
    assert secret not in durable
    assert "junk" in durable

    exc = RuntimeError(raw)
    rendered = render_exception(exc)
    assert secret not in str(rendered.message)
    assert "junk" not in str(rendered.message)
    assert secret not in str(rendered.stacktrace)
    assert "junk" not in str(rendered.stacktrace)
    assert secret not in str(rendered.raw_stacktrace)
    assert "junk" in str(rendered.raw_stacktrace)

    safe = safe_exception_message(exc)
    assert secret not in safe
    assert "junk" not in safe


@pytest.mark.parametrize("aws_key", _AWS_SECRET_KEY_SPELLINGS)
def test_credential_after_aws_secret_on_escaped_newline_is_masked_across_surfaces(
    aws_key: str,
) -> None:
    """An escaped newline after an AWS secret access key must not let the AWS
    lane swallow the following ``Authorization:`` marker and its bearer token.
    The same masking holds on every public telemetry and durable surface."""
    from taskq.obs._redact_exc import mask_credentials, mask_credentials_only, scrub_exception_field

    aws_value = "AWSKEYCANARY123"
    bearer = "TOPSECRET123"
    escaped = f"{aws_key}={aws_value}\\nAuthorization: Bearer {bearer}"
    exc = RuntimeError(escaped)
    rendered = render_exception(exc)
    repr_exc = RuntimeError(f"{aws_key}={aws_value}\nAuthorization: Bearer {bearer}")

    surfaces = {
        "safe_exception_message": safe_exception_message(exc),
        "mask_credentials": mask_credentials(escaped),
        "mask_credentials_only": mask_credentials_only(escaped),
        "render_exception.message": str(rendered.message),
        "render_exception.stacktrace": str(rendered.stacktrace),
        "render_exception.raw_stacktrace": str(rendered.raw_stacktrace),
        "scrub_exception_field": str(scrub_exception_field("error", repr(repr_exc))),
    }
    for surface, text in surfaces.items():
        assert aws_value not in text, f"{surface} leaked the AWS secret"
        assert bearer not in text, f"{surface} leaked the bearer token after the escaped marker"


@pytest.mark.parametrize("aws_key", _AWS_SECRET_KEY_SPELLINGS)
def test_escaped_detail_after_aws_secret_is_dropped_from_telemetry_surfaces(
    aws_key: str,
) -> None:
    """The AWS secret lane must not consume an escaped ``DETAIL:`` marker: the
    telemetry surfaces drop the row value, while the credential-only durable
    surfaces mask the AWS key and keep the DETAIL row value inside the trust
    boundary."""
    from taskq.obs._redact_exc import mask_credentials, mask_credentials_only, scrub_exception_field

    canary = "CANARY-98765"
    aws_value = "AWSKEYCANARY123"
    escaped = f"head {aws_key}={aws_value}\\nDETAIL:  Key (idempotency_key)=({canary}) exists."
    exc = RuntimeError(escaped)
    rendered = render_exception(exc)
    repr_exc = RuntimeError(
        f"head {aws_key}={aws_value}\nDETAIL:  Key (idempotency_key)=({canary}) exists."
    )

    telemetry_surfaces = {
        "safe_exception_message": safe_exception_message(exc),
        "mask_credentials": mask_credentials(escaped),
        "render_exception.message": str(rendered.message),
        "render_exception.stacktrace": str(rendered.stacktrace),
        "scrub_exception_field": str(scrub_exception_field("error", repr(repr_exc))),
    }
    for surface, text in telemetry_surfaces.items():
        assert aws_value not in text, f"{surface} leaked the AWS secret"
        assert canary not in text, f"{surface} leaked the DETAIL row value"

    durable_surfaces = {
        "mask_credentials_only": mask_credentials_only(escaped),
        "render_exception.raw_stacktrace": str(rendered.raw_stacktrace),
    }
    for surface, text in durable_surfaces.items():
        assert aws_value not in text, f"{surface} leaked the AWS secret"
        assert canary in text, f"{surface} dropped the durable DETAIL row value"


def test_scrub_text_keeps_detail_but_still_masks_credentials_when_redaction_is_disabled() -> None:
    """The toggle lifts the DETAIL drop only -- every credential rule still
    runs, so an operator debugging a constraint violation cannot thereby ship
    a password."""
    import taskq.obs._redact_exc as redact_mod

    opaque = "smQ7_wJ8mP2xLk9ZhR4tNvBc3dF6gH1jY0pQ5sV2eT8o"
    redact_mod.set_exception_redaction_enabled(False)
    try:
        text = (
            "DETAIL: would-be-dropped\nAuthorization: Bearer "
            + opaque
            + "\nExceptionGroup: x\\n| | DETAIL: escaped-gutter-row"
        )
        out = redact_mod._scrub_text(text)
    finally:
        redact_mod.set_exception_redaction_enabled(True)
    assert "would-be-dropped" in out
    # The repr()-flattened ExceptionGroup form is the same rule's other lane.
    assert "escaped-gutter-row" in out
    assert opaque not in out


def test_libpq_password_inside_an_exception_group_stacktrace_is_masked() -> None:
    """The password-family masks run on the whole rendered stacktrace, same as
    the DETAIL masks -- a libpq ``password=`` shape sitting in a sub-exception's
    message inside an ``ExceptionGroup`` must not survive the ``| ``-prefixed
    rendering ``traceback.format_exception`` gives group members, even though
    (unlike the DETAIL regex) the credential regexes are not line-anchored and
    so do not need a matching prefix carve-out."""
    try:
        try:
            raise RuntimeError("conn failed: host=db user=app password=hunter2")
        except RuntimeError as inner:
            raise ExceptionGroup("group", [inner]) from None
    except ExceptionGroup as group:
        span = _RecordingSpan()
        record_exception_safe(span, group)  # type: ignore[arg-type]  # Why: structural stand-in for opentelemetry Span.

    _, attrs = span.events[0]
    trace = attrs["exception.stacktrace"]
    assert "hunter2" not in trace
    assert "password=***" in trace
    assert "ExceptionGroup" in trace


def test_uri_query_param_password_inside_a_nested_exception_group_is_masked() -> None:
    """Same as above, one nesting level deeper (doubled ``| `` prefix), for the
    URI query-param spelling rather than the libpq keyword/value spelling."""
    try:
        try:
            try:
                raise RuntimeError("postgresql://db/jobs?PASSWORD=hunter2")
            except RuntimeError as inner:
                raise ExceptionGroup("inner-group", [inner]) from None
        except ExceptionGroup as inner_group:
            raise ExceptionGroup("outer-group", [inner_group]) from None
    except ExceptionGroup as outer_group:
        span = _RecordingSpan()
        record_exception_safe(span, outer_group)  # type: ignore[arg-type]  # Why: structural stand-in for opentelemetry Span.

    _, attrs = span.events[0]
    trace = attrs["exception.stacktrace"]
    assert "hunter2" not in trace
    assert "password=***" in trace.lower()


def test_libpq_password_survives_through_chained_cause_and_implicit_context() -> None:
    """A DSN password can appear on either link of a chained exception -- the
    explicit ``raise ... from cause`` form and the implicit ``__context__``
    TaskQ gets for free from a bare ``except``/``raise`` inside it -- and both
    render into the same traceback text that reaches the span."""
    # Explicit __cause__.
    try:
        try:
            raise RuntimeError("host=db user=app password=hunter2")
        except RuntimeError as inner:
            raise RuntimeError("outer failure") from inner
    except RuntimeError as outer:
        span = _RecordingSpan()
        record_exception_safe(span, outer)  # type: ignore[arg-type]  # Why: structural stand-in for opentelemetry Span.
    _, attrs = span.events[0]
    assert "hunter2" not in attrs["exception.stacktrace"]

    # Implicit __context__ (no `from`).
    try:
        try:
            raise RuntimeError("postgresql://db/jobs?sslpassword=hunter2")
        except RuntimeError:
            raise RuntimeError("outer failure, unrelated")  # noqa: B904  # Why: this case exists to exercise the implicit-__context__ chain; an explicit `from` would change the shape under test.
    except RuntimeError as outer2:
        span2 = _RecordingSpan()
        record_exception_safe(span2, outer2)  # type: ignore[arg-type]  # Why: structural stand-in for opentelemetry Span.
    _, attrs2 = span2.events[0]
    assert "hunter2" not in attrs2["exception.stacktrace"]


def test_repr_flattened_libpq_password_is_masked() -> None:
    """``repr(exc)`` is a majority log idiom (``error=repr(exc)``) and does not
    escape a credential shape the way it escapes a real newline -- the
    password-family regexes are not newline-anchored like the DETAIL pair, so
    they must bite directly on the repr text with no companion escaped-form
    pattern needed. Pinning that here rather than assuming it from the DETAIL
    behaviour, since the two mask families reach the text through different
    mechanisms."""
    from taskq.obs._redact_exc import _scrub_text

    exc = Exception("host=db user=app password=hunter2")
    scrubbed = _scrub_text(repr(exc))
    assert "hunter2" not in scrubbed
    assert "password=***" in scrubbed


@pytest.mark.parametrize(
    "raw",
    [
        "postgresql://db/jobs?password=hun.ter2$",
        "postgresql://db/jobs?password=a(b)c+d*e[f]",
        "host=db user=app password=hun.ter2$",
        "host=db user=app password=a(b)c+d*e[f]",
    ],
    ids=[
        "query-param-regex-metachars",
        "query-param-more-metachars",
        "libpq-regex-metachars",
        "libpq-more-metachars",
    ],
)
def test_password_containing_regex_metacharacters_is_fully_masked(raw: str) -> None:
    """The masked VALUE is matched by a character class, never re-interpreted
    as a regex fragment -- a password that happens to contain characters with
    regex meaning (``.``, ``$``, ``(``, ``)``, ``+``, ``*``, ``[``, ``]``) is
    ordinary data to ``re.sub`` and must be masked whole, not partially matched
    or corrupting the substitution."""
    safe = safe_exception_message(Exception(raw))
    assert "***" in safe
    for fragment in ("hun.ter2$", "a(b)c+d*e[f]"):
        assert fragment not in safe


def test_url_encoded_password_value_is_masked_as_written() -> None:
    """A percent-encoded password in a query string is masked as the literal
    encoded token it is -- the redactor must not need to URL-decode first to
    find the boundary, and the encoded form itself is exactly as sensitive as
    the decoded one (it round-trips through any URL decoder downstream)."""
    safe = safe_exception_message(Exception("postgresql://db/jobs?password=hun%40secret%3D"))
    assert "hun%40secret%3D" not in safe
    assert "password=***" in safe


def test_libpq_password_at_end_of_string_with_no_trailing_delimiter_is_masked() -> None:
    """The unquoted libpq value class stops at whitespace or ``&`` -- when the
    secret is the last thing in the string, with no trailing delimiter
    at all, the value must still be consumed to the true end of the string
    rather than left dangling because no delimiter was found to stop at."""
    safe = safe_exception_message(Exception("host=db port=5432 user=app password=hunter2"))
    assert safe == "host=db port=5432 user=app password=***"


def test_sslpassword_libpq_form_at_end_of_string_is_masked() -> None:
    """Same end-of-string boundary, for the ``sslpassword`` keyword rather than
    ``password`` -- the issue's third named spelling, in the shape most likely
    to appear (the TLS key passphrase is typically the last keyword in a
    hand-built conninfo string)."""
    safe = safe_exception_message(Exception("host=db user=app sslpassword=hunter2"))
    assert safe == "host=db user=app sslpassword=***"


# ── the repr channel: repr()-flattened DETAIL lines ──
#
# The repr channel -- the ``error=repr(exc)`` majority log idiom -- renders
# the newline before DETAIL as the literal two characters ``\\n``, and an
# ExceptionGroup's rendering puts ``| ``/``+`` gutter markers after it. The
# ``pg_detail_lines`` rule sees through both: a marker-prefixed detail line
# inside an exception message is scrubbed whether it sits on its own line or
# is flattened into a repr, and the rule is fail-closed -- a value whose tail
# matches no safe delimiter is scrubbed through end of line. The pins below
# cover the shapes, and the line boundary, through the log channel's real
# composition.


def test_repr_channel_scrubs_marker_prefixed_detail_lines() -> None:
    """The repr channel must see through the same marker prefixes the line
    channel does: ``repr()`` flattens the newline before DETAIL into the
    literal ``\\n`` two-char sequence, and any markers the message carries
    ride right after it.

    Every shape below leaks its row value if the flattened form is not
    recognised -- including the group shape where repr renders the member
    inline, and the embedded-traceback shape where the flattened line is one
    physical line among real newlines.
    """
    from taskq.obs._redact_exc import scrub_exception_field

    def _marker_detail_message() -> str:
        return "some failure\n| | DETAIL:  Key (identity_key)=(" + "tenant-secret-88" + ") exists."

    # (1) A plain exception whose message carries a marker-prefixed detail
    # line: repr flattens the newline, the markers ride the escaped anchor.
    safe = scrub_exception_field("error", repr(RuntimeError(_marker_detail_message())))
    assert isinstance(safe, str)  # Why: narrows the object return for the membership asserts.
    assert "tenant-secret-88" not in safe
    assert "some failure" in safe  # the diagnostic template survives

    # (2) The same exception inline in an ExceptionGroup's list: repr
    # renders the member inline (no marker lines of its own), so the
    # markers can only come from the message text -- and the closers run
    # the scrub must stop at is the GROUP's, not the value's.
    group = ExceptionGroup("group", [RuntimeError(_marker_detail_message())])
    safe = scrub_exception_field("error", repr(group))
    assert isinstance(safe, str)  # Why: see above.
    assert "tenant-secret-88" not in safe
    # The group structure and its closers survive (the repr-tail leg).
    assert safe.endswith("ExceptionGroup('group', [RuntimeError('some failure')])")

    # (3) Dense markers, no whitespace between them: the class must not
    # assume the ``| `` spaced rendering.
    dense = RuntimeError("some failure\n||DETAIL:  Key (k)=(" + "tenant-secret-88" + ") exists.")
    safe = scrub_exception_field("error", repr(dense))
    assert isinstance(safe, str)  # Why: see above.
    assert "tenant-secret-88" not in safe

    # (4) A repr line embedded in a rendered traceback (real newlines
    # around it) -- the documented multiline case, now with markers: the
    # escaped anchor must see through them there too.
    embedded = (
        "Traceback (most recent call last):\n"
        '  File "app.py", line 3, in run\n'
        "RuntimeError('some failure\\n| | DETAIL:  Key (k)=(" + "tenant-secret-88" + ") exists.')\n"
        "during handling, another exception occurred"
    )
    safe = scrub_exception_field("error_traceback", embedded)
    assert isinstance(safe, str)  # Why: see above.
    assert "tenant-secret-88" not in safe
    assert "Traceback (most recent call last):" in safe
    assert "another exception occurred" in safe


def test_repr_channel_boundary_is_line_shaped_detail_only() -> None:
    """The deliberate boundary both channels share: a DETAIL that is not
    line-initial -- no real newline, no escaped newline, no marker prefix
    before it on the line -- is not a DETAIL *line*, and neither channel
    scrubs it.

    This is the redactor's standing shape law (true at ``bd30c1b`` and on
    main before the marker work, for ``boom DETAIL:`` exactly as for
    ``boom | | DETAIL:``): Postgres renders DETAIL at the start of its own
    line, and every carve-out since (markers, repr flattening) widens what
    counts as the START of that line -- never where on the line the anchor
    may sit. Covering a mid-line anchor would mean unanchored ``DETAIL``
    matching, which scrubs non-value text (any message quoting the word)
    and is its own over-redaction bug. Pinned so the next reader sees the
    boundary is a decision, not an oversight.
    """
    from taskq.obs._redact_exc import scrub_exception_field

    midline = repr(RuntimeError("boom | | DETAIL:  Key (k)=(" + "subject-1" + ") exists."))
    safe = scrub_exception_field("error", midline)
    assert isinstance(safe, str)  # Why: narrows the object return for the membership asserts.
    assert "subject-1" in safe, (
        "if this ever scrubs, an unanchored DETAIL matcher crept in -- "
        "check what else it now deletes"
    )
    # ...while the same text with a newline before the markers is a
    # marker-prefixed detail line and must be scrubbed (the parity case).
    lined = repr(RuntimeError("boom\n| | DETAIL:  Key (k)=(" + "subject-2" + ") exists."))
    safe = scrub_exception_field("error", lined)
    assert isinstance(safe, str)  # Why: see above.
    assert "subject-2" not in safe


def test_repr_escaped_terminator_cannot_cross_a_line_boundary() -> None:
    """A CR/LF boundary inside the flattened repr must end the DETAIL run:
    the scrub deletes the whole value and never peers past the line end.

    The discipline this pins (a DETAIL value carrying a quote and closers
    must not fool the terminator into stopping mid-value) now lives in
    ``tors``'s fail-closed ``pg_detail_lines`` rule, which deletes through
    the value and keeps only the repr's own closing punctuation. The
    security property is asserted directly: no fragment of the value
    survives, whether or not it carries a quote+closers tail, and text on
    the next physical line is out of the line-bounded run's reach.
    """
    from taskq.obs._redact_exc import scrub_exception_field

    # The cr-rendered blank line shape: the value carries
    # quote + closers + a cr/lf boundary.
    crlf = (
        "RuntimeError('some failure\\nDETAIL:  Key (k)=('"
        + "PART1-SECRET-VALUE"
        + "')]\r\n\r\nPART2-SECRET-TAIL more')"
    )
    safe = scrub_exception_field("error", crlf)
    assert isinstance(safe, str)  # Why: narrows the object return for the membership asserts.
    assert "PART1-SECRET-VALUE" not in safe
    assert "PART1" not in safe, (
        "a fragment of the DETAIL value survived -- the scrub stopped at the "
        "mid-value quote instead of failing closed through the value"
    )
    # The line-wise boundary, stated directly: text on the next physical
    # line is outside this line-bounded scrub's reach (``.`` never crosses
    # a real newline) -- identically for the shape and its no-closers
    # control below. Covering the next line is the line-channel's job on
    # real-newline text, not the repr channel's.
    assert "PART2-SECRET-TAIL" in safe

    # The control -- same structure, no quote+closers in the value -- scrubs
    # its detail line and leaves the next line alone: the shape above must
    # not scrub less of its own line than the control does.
    control = "RuntimeError('some failure\\nDETAIL:  Key (k)=(PART1-PLAIN-VALUE)\r\n\r\nPART2-CONTROL more')"
    safe_control = scrub_exception_field("error", control)
    assert isinstance(safe_control, str)  # Why: see above.
    assert "PART1-PLAIN-VALUE" not in safe_control
    assert "PART2-CONTROL" in safe_control


def test_repr_line_embedded_in_a_traceback_keeps_its_closers() -> None:
    """The documented case the closers leg EXISTS for, pinned explicitly:
    a repr line inside a rendered traceback ends with its ``')`` (or
    ``')])``) closers at end of line, and the scrub keeps them while
    dropping the DETAIL payload -- no-newline-crossing must not cost the
    repr tail its terminator.

    This is the fixture the F5 fix had to stay green against: a
    terminator narrowed to end-of-string would eat these closers (more
    deletion, permitted by the law, but pointless diagnostic loss the leg
    exists to avoid); ``[ \\t]*$`` keeps them.
    """
    from taskq.obs._redact_exc import scrub_exception_field

    embedded = (
        "Traceback (most recent call last):\n"
        '  File "app.py", line 3, in run\n'
        "RuntimeError('some failure\\nDETAIL:  Key (k)=("
        + "subject-424242"
        + ") already exists.')\n"
        "during handling, another exception occurred"
    )
    safe = scrub_exception_field("error_traceback", embedded)
    assert isinstance(safe, str)  # Why: narrows the object return for the membership asserts.
    assert "subject-424242" not in safe
    # The closers are kept: the scrub stopped at the repr tail, not at the
    # line end (which would have amputated `')`).
    assert "RuntimeError('some failure')" in safe
    # The real traceback lines around the repr line are untouched.
    assert "Traceback (most recent call last):" in safe
    assert "another exception occurred" in safe


# ── bearer / JWT / aws-signature credential masks (issue #317) ───────────
#
# A managed-identity access token reached logs through ``error=str(exc)``:
# an azure-identity-shaped ``HttpResponseError`` appends the HTTP body to
# ``str(exc)``, the body carries a raw bearer JWT, and the scrub pipeline's
# masks (detail lines, URI userinfo, password-family query params) matched
# none of it. These tests pin the new masks and the false-positive boundary:
# a conservative JWT shape must not mangle short ids or non-JWT base64.

_ACCESS_TOKEN = (
    "eyJ0eXAiOiJKV1QiLCJhbGciOiJSUzI1NiJ9"
    ".eyJhdWQiOiJkYi1jbGllbnQiLCJpc3MiOiJodHRwczovL3N0cy5uZXQifQ"
    ".KmZ0Y2hfNFJlNGxseV9zZWNyZXRfc2lnbmF0dXJlX2J5dGVz"
)


class _HttpResponseShapedError(Exception):
    """Mimics azure.core's ``HttpResponseError``: ``str(exc)`` appends the
    HTTP response body, which is where a managed-identity token lives."""

    def __init__(self, body: str) -> None:
        super().__init__("ManagedIdentityCredential authentication failed")
        self._body = body

    def __str__(self) -> str:
        return f"{self.args[0]}\nContent: {self._body}"


def test_access_token_in_http_response_body_is_masked_on_the_error_field() -> None:
    """The triage's repro shape, end to end through the exact call the log
    pipeline makes: the token must not survive, and the DSN control must
    still mask the way it always has."""
    from taskq.obs._redact_exc import scrub_exception_field

    exc = _HttpResponseShapedError(f'{{"access_token": "{_ACCESS_TOKEN}", "token_type": "Bearer"}}')
    scrubbed = scrub_exception_field("error", str(exc))
    assert isinstance(scrubbed, str)  # Why: narrows the object return for the membership asserts.
    assert _ACCESS_TOKEN not in scrubbed, "access token reached the scrubbed error field"
    assert "***" in scrubbed

    # The scrub must not have cost the diagnostic: the provider failure
    # itself and the "Content:" separator stay for the operator.
    assert "ManagedIdentityCredential" in scrubbed

    # DSN control: unchanged behaviour on the shape the URI mask exists for.
    dsn = "connect failed: postgresql://taskq:hunter2@db.internal:5432/taskq"
    assert scrub_exception_field("error", dsn) == (
        "connect failed: postgresql://taskq:***@db.internal:5432/taskq"
    )


def test_access_token_is_masked_when_the_exception_object_is_passed_directly() -> None:
    """``error=exc`` (object, not string) renders through
    ``safe_exception_message`` and needs the same masks."""
    from taskq.obs._redact_exc import safe_exception_message

    exc = _HttpResponseShapedError(f'{{"access_token": "{_ACCESS_TOKEN}"}}')
    safe = safe_exception_message(exc)
    assert _ACCESS_TOKEN not in safe


@pytest.mark.parametrize(
    ("header_prefix", "scheme"),
    [
        ("Authorization: ", "Bearer"),
        ("authorization: ", "bearer"),
        ("Authorization:", "Bearer"),
        ("AUTHORIZATION  :  ", "BEARER"),
    ],
    ids=["plain", "lowercase", "no-space", "shouty-loose-space"],
)
def test_bearer_authorization_header_token_is_masked(header_prefix: str, scheme: str) -> None:
    from taskq.obs._redact_exc import _scrub_text

    out = _scrub_text(f"request rejected: {header_prefix}{scheme} {_ACCESS_TOKEN}")
    assert _ACCESS_TOKEN not in out
    # Header framing and scheme case stay verbatim; marker-scoped JWTs emit a
    # correlation token (`<scheme>~<12-hex>`) that is a fixed point.
    assert re.fullmatch(
        rf"request rejected: {re.escape(header_prefix)}{re.escape(scheme)}~[0-9a-f]{{12}}",
        out,
    ), f"unexpected bearer-JWT scrub output: {out!r}"
    assert _scrub_text(out) == out


def test_opaque_bearer_token_is_masked_even_when_not_jwt_shaped() -> None:
    """An opaque bearer token (no dot structure) must be caught by tors's
    ``auth_headers`` rule specifically: the JWT rule cannot see it."""
    from taskq.obs._redact_exc import _scrub_text

    opaque = "smQ7_wJ8mP2xLk9ZhR4tNvBc3dF6gH1jY0pQ5sV2eT8o"
    assert "." not in opaque
    out = _scrub_text(f"Authorization: Bearer {opaque} :: 401")
    assert opaque not in out
    assert out == "Authorization: Bearer *** :: 401"


# ── Bare scheme words and non-bearer authorization schemes ───────────────

# An opaque token with no dot structure and (realistic for a credential)
# digits in it.
_OPAQUE_BEARER_TOKEN = "v9xK2mQ7wR4tY6uI1oP3aS5dF8gH0jL2zC4vB6nM"
_BASIC_AUTH_B64_CREDS = "ZGVwbG95LWJvdDpWc21aN2Yza1Exd1A5eFIy"  # deploy-bot:<secret>


@pytest.mark.parametrize(
    "raw",
    [
        f"Bearer {_OPAQUE_BEARER_TOKEN}",  # the raw header value: no header name
        f"bearer {_OPAQUE_BEARER_TOKEN}",
        f"Token {_OPAQUE_BEARER_TOKEN}",  # the GitHub scheme, raw value
        f"Basic {_BASIC_AUTH_B64_CREDS}",  # base64 user:password, raw value
        f"Authorization: Token {_OPAQUE_BEARER_TOKEN}",  # rendered header, non-bearer scheme
        f"Authorization: Basic {_BASIC_AUTH_B64_CREDS}",
        f'"Authorization": "Token {_OPAQUE_BEARER_TOKEN}"',  # the quoted renderings
        f"{{'Authorization': 'Basic {_BASIC_AUTH_B64_CREDS}'}}",
        f"Bearer\t{_OPAQUE_BEARER_TOKEN}",  # a tab renders the frame too
    ],
    ids=[
        "bare-bearer",
        "bare-bearer-lower",
        "bare-token",
        "bare-basic",
        "header-token",
        "header-basic",
        "quoted-token",
        "quoted-repr-basic",
        "tab-frame",
    ],
)
def test_bare_scheme_and_non_bearer_scheme_credentials_are_masked(raw: str) -> None:
    """The bare header value (``Bearer <opaque>``, where the header name is the
    dict key rather than part of the value) and the ``Token``/``Basic`` scheme
    words must be masked alongside framed ``Authorization: Bearer`` headers so
    credential material never ships verbatim into logs or the audit ledger.
    Every framing here must leave only the scheme word and the ``***`` marker."""
    from taskq.obs._redact_exc import _scrub_text, mask_credentials

    out = mask_credentials(raw)
    assert _OPAQUE_BEARER_TOKEN not in out and _BASIC_AUTH_B64_CREDS not in out
    assert "***" in out, f"the frame was dropped, not redacted: {out!r}"
    # The audit path and the exception path share the chain.
    assert out == _scrub_text(raw)


@pytest.mark.parametrize(
    "prose",
    [
        "token revocation service",
        "basic authentication reviewer",
        "bearer bond custodian",
        "token bucket rate limiting",
    ],
    ids=["token-prose", "basic-prose", "bearer-prose", "token-bucket"],
)
def test_bare_scheme_words_in_prose_bind_verbatim(prose: str) -> None:
    """The over-redaction boundary of the bare-scheme pass: the common
    nouns "token"/"basic"/"bearer" followed by PROSE (no digit, or under
    the 16-char floor) must survive untouched -- the audit subject is
    honest attribution, and mangling it is its own falsification. The
    digit requirement is what makes the common-noun scheme words safe to
    pattern at all."""
    from taskq.obs._redact_exc import mask_credentials

    assert mask_credentials(prose) == prose


@pytest.mark.parametrize(
    "diagnostic",
    [
        "Bearer TokenExpired",
        "Bearer OAuth2",
        "Bearer credentials missing",
    ],
    ids=["expired", "scheme-name", "missing-credentials"],
)
def test_omitted_bare_bearer_rule_keeps_the_diagnostics_it_would_mangle(
    diagnostic: str,
) -> None:
    """``bare_bearer`` and ``bare_bearer_strict`` are deliberately left out
    of the selected rules.

    Both rewrite scheme-shaped diagnostic phrases such as ``Bearer
    TokenExpired`` and ``Bearer credentials missing`` into ``Bearer ***``,
    which is the operator's answer to "why did this request fail". The
    second half of this pin is that omission: the diagnosis survives verbatim
    AND a token behind a token name is still masked."""
    from taskq.obs._redact_exc import mask_credentials

    assert mask_credentials(diagnostic) == diagnostic

    anchored = f'Bearer access_token="{_OPAQUE_BEARER_TOKEN}"'
    out = mask_credentials(anchored)
    assert _OPAQUE_BEARER_TOKEN not in out
    assert out == 'Bearer access_token="***"'


def test_rfc6750_challenge_survives_credential_masking() -> None:
    """A ``WWW-Authenticate: Bearer realm="admin"`` challenge is not a
    credential and must stay readable: the realm is the operator's answer to
    "which auth scheme did the server demand".

    ``tors 0.25.0`` stopped ``bare_bearer`` from rewriting this shape, so this
    row no longer depends on the rule being omitted -- it pins the composed
    chain's output either way.
    """
    from taskq.obs._redact_exc import mask_credentials

    challenge = 'WWW-Authenticate: Bearer realm="admin"'

    assert mask_credentials(challenge) == challenge


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (
            'Authorization: Digest username="u", realm="r", nonce="n", response="abcdef0123"',
            "Authorization: Digest ***",
        ),
        ('Authorization: Hawk id="abc", ts="123", mac="deadbeef"', "Authorization: Hawk ***"),
        # Real-shaped AWS access keys (AKIA + 16 chars) are correlated by
        # scrub_secrets first; auth_headers_strict then replaces the whole
        # structured payload, trading the ~<12-hex> correlation token for
        # fail-closed masking.
        ('Authorization: ApiKey key="AKIAIOSFODNN7EXAMPLE"', "Authorization: ApiKey ***"),
        (
            "Authorization: AWS4-HMAC-SHA256 "
            "Credential=AKIAIOSFODNN7EXAMPLE/20261219/us-east-1/s3/aws4_request, "
            "SignedHeaders=host, Signature=abcdef0123456789",
            "Authorization: AWS4-HMAC-SHA256 ***",
        ),
        ("Authorization: CustomScheme k1, k2", "Authorization: ***"),
        ("Authorization: opaque_tok status=500", "Authorization: ***"),
        ("Authorization: granted", "Authorization: ***"),
        ('Authorization: "Bearer\\"unclosed', 'Authorization: "***'),
        ('Authorization: "Digest username=\\"u\\"', 'Authorization: "Digest ***'),
        ("Authorization: opaque_tok, next=2", "Authorization: ***, next=2"),
    ],
    ids=[
        "digest",
        "hawk",
        "api-key",
        "aws4",
        "unknown-scheme",
        "schemeless",
        "single-opaque",
        "malformed-bearer-quote",
        "malformed-digest-quote",
        "boundary-tail",
    ],
)
def test_strict_auth_header_rule_masks_opaque_authorization_values(raw: str, expected: str) -> None:
    """``auth_headers_strict`` closes the non-Bearer/Token/Basic Authorization
    schemes and fails closed on opaque, schemeless, and malformed-quote
    values, while keeping boundary-shaped tails such as ``next=2``."""
    from taskq.obs._redact_exc import _scrub_text

    out = _scrub_text(raw)

    assert out == expected
    assert _scrub_text(out) == out


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (
            '{"Authorization": "Digest username=\\"u\\", response=\\"abcdef0123\\""}',
            '{"Authorization": "Digest ***"}',
        ),
        (
            "{'Authorization': 'Digest username=\"u\", response=\"abcdef0123\"'}",
            "{'Authorization': 'Digest ***'}",
        ),
        (
            '{\\"Authorization\\": \\"Digest username=\\\\\\"u\\\\\\", response=\\\\\\"abcdef0123\\\\\\"\\"}',
            '{\\"Authorization\\": \\"Digest ***\\"}',
        ),
    ],
    ids=["json", "python-repr", "escaped-json"],
)
def test_strict_auth_header_rule_masks_digest_in_serialized_frames(raw: str, expected: str) -> None:
    """SDK errors render headers as JSON, Python reprs, and escaped JSON."""
    from taskq.obs._redact_exc import _scrub_text

    out = _scrub_text(raw)

    assert "abcdef0123" not in out
    assert out == expected


def test_strict_auth_header_fail_closed_trade_pins_glued_tail_consumption() -> None:
    """``auth_headers_strict`` can consume a glued tail after a masked
    credential (``:: 401`` becomes ``***``) while preserving boundary-shaped
    logfmt tails such as ``status=500``. The trade is deliberate: failing
    closed beats leaving a credential glued to the next token."""
    from taskq.obs._redact_exc import _scrub_text

    glued = _scrub_text(f"Authorization: Bearer {_ACCESS_TOKEN} :: 401")
    assert _ACCESS_TOKEN not in glued
    assert re.fullmatch(r"Authorization: Bearer~[0-9a-f]{12} \*\*\*", glued), glued

    boundary = _scrub_text(f"Authorization: Bearer {_ACCESS_TOKEN} status=500")
    assert _ACCESS_TOKEN not in boundary
    assert re.fullmatch(r"Authorization: Bearer~[0-9a-f]{12} status=500", boundary), boundary


def test_nested_pem_block_keeps_its_correlation_token_in_an_auth_header() -> None:
    """A private-key PEM block survives as its ``PEM~<12-hex>`` correlation
    token inside an ``Authorization:`` header too, and a certificate block
    (not a secret family) stays untouched outside auth headers."""
    from taskq.obs._redact_exc import _scrub_text

    pem = "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBg\n-----END PRIVATE KEY-----"
    out = _scrub_text(f"Authorization: {pem}")
    assert "MIIEvQ" not in out
    assert re.fullmatch(r"Authorization: PEM~[0-9a-f]{12}", out), out

    cert = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----"
    assert _scrub_text(f"x: {cert}") == f"x: {cert}"


def test_bearer_correlation_token_survives_the_strict_auth_header_rule() -> None:
    """The ``Bearer~<12-hex>`` token ``scrub_secrets`` writes is a fixed point
    of the strict auth-header rule, with or without a boundary-shaped tail."""
    from taskq.obs._redact_exc import _scrub_text

    token = "Authorization: Bearer~72035ff4e252"
    assert _scrub_text(token) == token
    assert _scrub_text(f"{token} status=500") == f"{token} status=500"


def test_bare_scheme_digitless_long_value_rides_documented() -> None:
    """The bare-scheme pass's stated fail-open limit, pinned as a decision:
    a 16+ char single-case value with no digit after a bare scheme word rides.
    That shape guard is what keeps "token"/"basic" out of prose, and its
    cost is a digit-free token in that alphabet -- TaskQ's own bearer tokens
    have no length or digit floor
    (``taskq._token_auth.validate_bearer_token_value``). An ``eyJ``-led JWT is
    caught by the JWT rule even with no scheme word in front of it."""
    from taskq.obs._redact_exc import mask_credentials

    digitless = "abcdefghijklmnop"  # 16 chars: over the floor, no digits
    prose = f"token {digitless}"
    assert mask_credentials(prose) == prose
    assert mask_credentials(prose) is prose, (
        "a digitless prose match is still clean text and must not allocate"
    )
    # No scheme word and no token name around it: only the JWT rule can
    # claim this one.
    assert _ACCESS_TOKEN not in mask_credentials(f"body {_ACCESS_TOKEN} rejected")


def test_bare_scheme_scan_stays_bounded_on_long_digitless_runs() -> None:
    """The ``auth_headers`` rule's scan of a long digitless value (the prose
    side of the shape guard) must stay linear in the text: a poison subject
    with a huge digitless run after "token" runs synchronously on the event
    loop at audit-record time."""
    import time

    from taskq.obs._redact_exc import mask_credentials

    text = "token " + "a" * 100_000
    start = time.perf_counter()
    out = mask_credentials(text)
    elapsed = time.perf_counter() - start
    assert out == text  # digitless prose rides
    assert elapsed < 0.25, f"bare-scheme scan blew the budget: {elapsed:.3f}s"


def test_jwt_shaped_token_is_masked_without_a_bearer_header() -> None:
    """A bare JWT (no ``Authorization:`` prefix around it) is masked too:
    response bodies quote the token raw."""
    from taskq.obs._redact_exc import _scrub_text

    out = _scrub_text(f"token {_ACCESS_TOKEN} rejected: expired")
    assert _ACCESS_TOKEN not in out
    assert out == "token *** rejected: expired"


def test_jwt_inside_a_bearer_header_is_masked_once_without_residue() -> None:
    """Bearer-JWT secret scrubbing and log passes compose: the marker-scoped
    JWT rule emits a correlation token, and nothing it writes re-triggers a
    later pass."""
    from taskq.obs._redact_exc import _scrub_text

    raw = f"connect failed: postgresql://u:pw@h/db response: Authorization: Bearer {_ACCESS_TOKEN}"
    out = _scrub_text(raw)
    assert _ACCESS_TOKEN not in out
    assert "pw@" not in out
    assert re.fullmatch(
        r"connect failed: postgresql://u:\*\*\*@h/db response: Authorization: Bearer~[0-9a-f]{12}",
        out,
    ), f"unexpected composed bearer-JWT output: {out!r}"
    assert _scrub_text(out) == out
    # Correlation: the same bearer JWT yields the same token across messages,
    # while a distinct JWT yields a distinct token.
    same_token = out.rsplit(" ", 1)[-1]
    assert _scrub_text(f"retry: Authorization: Bearer {_ACCESS_TOKEN}").endswith(same_token)
    other_jwt = f"{_ACCESS_TOKEN[:-4]}ZZZZ"
    other_out = _scrub_text(f"retry: Authorization: Bearer {other_jwt}")
    assert other_jwt not in other_out
    assert re.fullmatch(r"retry: Authorization: Bearer~[0-9a-f]{12}", other_out)
    assert other_out.rsplit(" ", 1)[-1] != same_token


def test_x_amz_signature_query_param_is_masked() -> None:
    """Presigned-S3-style query strings: the signature hex is credential
    material and the password-family param mask does not cover the name."""
    from taskq.obs._redact_exc import _scrub_text

    raw = (
        "GET https://s3.example.test/bucket/obj"
        "?X-Amz-Algorithm=AWS4-HMAC-SHA256"
        "&X-Amz-Signature=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        "&X-Amz-Expires=60 failed"
    )
    out = _scrub_text(raw)
    assert "0123456789abcdef" not in out
    assert "X-Amz-Signature=***" in out
    assert "X-Amz-Algorithm=AWS4-HMAC-SHA256" in out  # non-credential params stay


def test_short_sig_query_param_is_masked() -> None:
    """``sig=`` in a query string (the other common presign spelling) is
    masked whatever the hex length."""
    from taskq.obs._redact_exc import _scrub_text

    out = _scrub_text("download failed: https://svc.example.test/obj?sig=deadbeefdeadbeef")
    assert "deadbeef" not in out
    assert "sig=***" in out


@pytest.mark.parametrize(
    "benign",
    [
        "version 1.2.3 deployed",  # dotted, but segments far too short
        "job abc-123.def-456.ghi-789 finished",  # three segments, all short
        "digest c2VjcmV0c2VjcmV0c2VjcmV0c2VjcmV0",  # base64 blob, no dots: not JWT-shaped
        "pair aaaaaaaaaaaaaaaa.bbbbbbbbbbbbbbbb ok",  # two segments, not three
        "epoch ms 1758451200000.125 has a dot",  # numeric, single dot
        "plain failure: connection refused after 3 attempts",
    ],
    ids=["semver", "short-ids", "base64-blob", "two-segments", "numeric-dot", "clean"],
)
def test_benign_dotted_and_base64_like_strings_survive_scrubbing(benign: str) -> None:
    """The JWT shape is deliberately conservative (three base64url segments,
    each 16+ chars): short ids, semvers and non-JWT base64 must come through
    the scrub byte-identical."""
    from taskq.obs._redact_exc import _scrub_text

    assert _scrub_text(benign) == benign


# ── the masks' second pass: what the #317 masks still missed ─────────────────
#
# Every test below was run against the d1cebcf1 shape of the fix and failed
# there before its source change landed here (red/green). The holes:
#
# * a bearer header rendered with quotes around it -- the JSON and Python
#   repr shapes (``"Authorization": "Bearer ..."``, ``{'Authorization':
#   'Bearer ...'}``) -- sat between the name and the colon and the bearer
#   pattern only allowed spaces and tabs there. A JWT under such a header
#   escaped via the JWT pass, but an opaque token escaped entirely.
# * an opaque access token under its own name in a response body (the
#   module docstring promised raw body tokens were covered; only the
#   JWT-shaped ones were). OAuth token names are credential carriers by
#   RFC 6749 regardless of the token's shape, so the value is masked by
#   name now.
# * a CloudFront-style ``Signature=`` query parameter: also a presigned
#   aws credential, and its value is base64url, which the hex-only value
#   class could not even partially claim.
# * a percent-encoded ``sig=`` value: the value class stopped at ``%`` and
#   the tail rode through after the mask.

_OPAQUE = "smQ7_wJ8mP2xLk9ZhR4tNvBc3dF6gH1jY0pQ5sV2eT8o"
_OPAQUE_2 = "Zx9QpW3mK7rT2vY8bN5cD1fG4hJ6lS0aE3uIoPqRtUwMzX2"


@pytest.mark.parametrize(
    "raw",
    [
        f'{{"headers": {{"Authorization": "Bearer {_OPAQUE}"}}}}',
        f"KeyError: {{'Authorization': 'Bearer {_OPAQUE}'}}",
        f'ValueError(\'body {{\\"Authorization\\": \\"Bearer {_OPAQUE}\\"}} rejected\')',
    ],
    ids=["json-double", "repr-single", "escaped-json-in-repr"],
)
def test_quoted_bearer_header_forms_are_masked(raw: str) -> None:
    """A quote between the header name and its colon (JSON payload, Python
    repr, a repr()d JSON string) must not blind the bearer mask: an opaque
    token under such a header is invisible to the JWT pass, so the bearer
    pass itself has to claim it. The masked form keeps the ``Bearer`` text
    and the surrounding quotes readable."""
    from taskq.obs._redact_exc import _scrub_text

    out = _scrub_text(raw)
    assert _OPAQUE not in out, f"opaque bearer token survived: {out!r}"
    assert "Bearer ***" in out


@pytest.mark.parametrize(
    "raw",
    [
        f'{{"error": "oops", "access_token": "{_OPAQUE}", "token_type": "mac"}}',
        f"KeyError: {{'access_token': '{_OPAQUE}'}}",
        f'{{"accessToken": "{_OPAQUE}"}}',
        f'{{"ACCESS_TOKEN": "{_OPAQUE}"}}',
        f'{{"refreshToken": "{_OPAQUE}"}}',
        f'{{"idToken": "{_OPAQUE}"}}',
        f'{{"refresh_token": "{_OPAQUE}"}}',
        f'{{"id_token": "{_OPAQUE}"}}',
        f"GET /oauth2/token?access_token={_OPAQUE}&expires_in=3600 failed",
        f"grant_type=refresh_token&refresh_token={_OPAQUE}",
        f"token store dump: access_token: {_OPAQUE}",
        f'ValueError(\'body {{\\"access_token\\": \\"{_OPAQUE}\\"}} rejected\')',
        f"client_secret={_OPAQUE}",
        f'{{"client_secret": "{_OPAQUE}"}}',
    ],
    ids=[
        "json-body",
        "repr-single-quotes",
        "camel-case-access-token",
        "uppercase-access-token",
        "camel-case-refresh-token",
        "camel-case-id-token",
        "refresh-token",
        "id-token",
        "query-string",
        "form-body",
        "bare-colon",
        "escaped-json-in-repr",
        "client-secret-bare-equals",
        "client-secret-json",
    ],
)
def test_oauth_token_values_are_masked_by_name(raw: str) -> None:
    """An opaque (non-JWT) OAuth credential under its own name in a response
    body, a query string, a form body or a repr'd dict is credential material
    (RFC 6749) exactly like a JWT: the JWT pass cannot see it, so the token
    NAMES must be masked themselves. camelCase spellings, the client_secret
    name, and the repr()d ``\\\"`` form are the same credential."""
    from taskq.obs._redact_exc import _scrub_text

    out = _scrub_text(raw)
    assert _OPAQUE not in out, f"opaque token value survived: {out!r}"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (
            '{"access_token": "Zx9QpW3mK7rT2vY8bN5cD1fG4hJ6lS0aE3uIoPqRtUwMzX2~+/="}',
            '{"access_token": "***"}',
        ),
        (
            "GET /token?access_token=Zx9QpW3mK7rT2vY8bN5cD1fG4hJ6lS0aE3uIoPqRtUwMzX2~+/=&expires_in=3600",
            "GET /token?access_token=***&expires_in=3600",
        ),
    ],
    ids=["json", "query"],
)
def test_oauth_mask_consumes_the_b64token_symbol_alphabet(raw: str, expected: str) -> None:
    """RFC 6749's ``b64token`` alphabet includes ``~``, ``+``, ``/`` and
    trailing ``=``. Moving the value scan to tors must not stop at one of
    those characters and leave a credential suffix in the message."""
    from taskq.obs._redact_exc import _scrub_text

    token = "Zx9QpW3mK7rT2vY8bN5cD1fG4hJ6lS0aE3uIoPqRtUwMzX2~+/="
    out = _scrub_text(raw)

    assert token not in out
    assert out == expected


@pytest.mark.parametrize(
    "field",
    (
        "access_token",
        "refresh_token",
        "id_token",
        "accessToken",
        "refreshToken",
        "idToken",
        "client_secret",
    ),
)
@pytest.mark.parametrize(
    "escape",
    [
        "unicode-tail",
        "unicode-every-character",
        "escaped-solidus",
    ],
)
def test_oauth_json_escape_cannot_leave_a_decodable_credential_suffix(
    field: str, escape: str
) -> None:
    """JSON escapes are equivalent spellings of an OAuth b64token, not delimiters.

    A response body may escape any token character. The scrubbed JSON must decode
    to exactly the mask: a partial mask leaves the escaped suffix recoverable, and
    an all-escaped value must not bypass the named-field rule entirely.
    """
    import json

    secret = "Zx9QpW3mK7rT2vY8bN5cD1fG4hJ6lS0aE3uIoPqRtUwMzX2~/"
    if escape == "unicode-tail":
        encoded = secret[:-1] + r"\u002f"
    elif escape == "unicode-every-character":
        encoded = "".join(f"\\u{ord(char):04x}" for char in secret)
    else:
        encoded = secret.replace("/", r"\/")
    raw = f'{{"{field}": "{encoded}"}}'
    assert json.loads(raw)[field] == secret

    out = safe_exception_message(_HttpResponseShapedError(raw))

    body = out.split("Content: ", 1)[1]
    assert json.loads(body)[field] == "***"


@pytest.mark.parametrize("channel", ["python-repr", "escaped-json-repr", "double-encoded-json"])
@pytest.mark.parametrize("field", ["access_token", "client_secret"])
def test_oauth_json_escape_cannot_bypass_repr_channels(channel: str, field: str) -> None:
    """The same escaped credential must stay masked through Python repr,
    repr-of-JSON, and double-encoded JSON (``\\"``-quoted) lanes."""
    import ast
    import json

    secret = "Zx9QpW3mK7rT2vY8bN5cD1fG4hJ6lS0aE3uIoPqRtUwMzX2~/"
    encoded = "".join(f"\\u{ord(char):04x}" for char in secret)
    json_body = f'{{"{field}": "{encoded}"}}'
    if channel == "python-repr":
        raw = repr({field: encoded})
    elif channel == "escaped-json-repr":
        raw = repr(json_body)
    else:
        raw = json.dumps(json_body)

    out = safe_exception_message(_HttpResponseShapedError(raw))

    body = out.split("Content: ", 1)[1]
    if channel == "python-repr":
        assert ast.literal_eval(body)[field] == "***"
    elif channel == "escaped-json-repr":
        assert json.loads(ast.literal_eval(body))[field] == "***"
    else:
        assert json.loads(json.loads(body))[field] == "***"


@pytest.mark.parametrize("field", ("access_token", "refresh_token", "id_token", "client_secret"))
@pytest.mark.parametrize(
    "escape",
    ["unicode-tail", "unicode-every-character", "escaped-solidus"],
)
def test_unquoted_escaped_oauth_value_masks_to_the_whole_value(field: str, escape: str) -> None:
    """An unquoted OAuth value with JSON backslash escapes must mask whole
    (``field=***``), without leaving a decodable suffix or shipping an
    all-escaped value verbatim."""
    from taskq.obs._redact_exc import _scrub_text

    secret = "Zx9QpW3mK7rT2vY8bN5cD1fG4hJ6lS0aE3uIoPqRtUwMzX2~/"
    if escape == "unicode-tail":
        encoded = secret[:-1] + r"\u002f"
    elif escape == "unicode-every-character":
        encoded = "".join(f"\\u{ord(char):04x}" for char in secret)
    else:
        encoded = secret.replace("/", r"\/")

    out = _scrub_text(f"{field}={encoded}")

    assert out == f"{field}=***", f"decodable suffix survived: {out!r}"


def test_unquoted_escaped_oauth_value_masks_inside_a_logged_message() -> None:
    """An interpolated log message carrying an unanchored, unquoted OAuth
    token with JSON escapes must mask the entire value."""
    from taskq.obs._redact_exc import _scrub_text

    secret = "Zx9QpW3mK7rT2vY8bN5cD1fG4hJ6lS0aE3uIoPqRtUwMzX2~/"
    encoded = secret[:-1] + r"\u002f"
    message = f"OAuth exchange failed for client_id=svc-taskq: access_token={encoded}"

    out = _scrub_text(message)

    assert secret not in out
    assert out == "OAuth exchange failed for client_id=svc-taskq: access_token=***", out


def test_oauth_value_quote_lanes_all_stay_masked() -> None:
    """Every framing stays masked for an escaped OAuth value: unquoted, the
    ``?``/``&``-anchored query form, and the double- and single-quoted forms
    all keep their full-value mask, and trailing parameters survive."""
    from taskq.obs._redact_exc import _scrub_text

    secret = "Zx9QpW3mK7rT2vY8bN5cD1fG4hJ6lS0aE3uIoPqRtUwMzX2~/"
    escaped = secret[:-1] + r"\u002f"

    assert _scrub_text(f"access_token={secret}") == "access_token=***"
    assert _scrub_text(f"?access_token={escaped}") == "?access_token=***"
    assert _scrub_text(f'{{"access_token": "{escaped}"}}') == '{"access_token": "***"}'
    assert _scrub_text(f"{{'access_token': '{secret[:-1]}'}}") == "{'access_token': '***'}"
    assert (
        _scrub_text(f"access_token={escaped}, client_id=svc") == "access_token=***, client_id=svc"
    )


@pytest.mark.parametrize(
    "suffix",
    ["&expires_in=3600", "; client_id=svc", " client_id=svc", "\nclient_id=svc"],
    ids=["ampersand", "semicolon", "space", "newline"],
)
def test_unquoted_escaped_oauth_value_preserves_trailing_delimiters(suffix: str) -> None:
    """The whole-value mask must stop at the same message delimiters as the
    query grammar: the credential disappears whole, while adjacent
    parameters and the next line remain readable."""
    from taskq.obs._redact_exc import _scrub_text

    secret = "Zx9QpW3mK7rT2vY8bN5cD1fG4hJ6lS0aE3uIoPqRtUwMzX2~/"
    escaped = secret[:-1] + r"\u002f"

    assert _scrub_text(f"access_token={escaped}{suffix}") == f"access_token=***{suffix}"


def test_oauth_mask_keeps_neighbouring_parameters_readable() -> None:
    """The token-value class must stop at the parameter delimiters: masking
    ``access_token=`` may not eat ``expires_in=3600`` (that is the
    over-redaction the password-family list exists to avoid)."""
    from taskq.obs._redact_exc import _scrub_text

    out = _scrub_text(f"GET /token?access_token={_OPAQUE}&expires_in=3600&scope=db")
    assert _OPAQUE not in out
    assert "expires_in=3600" in out
    assert "scope=db" in out


def test_two_secrets_in_one_message_are_both_masked() -> None:
    """Pass ordering and per-match greediness must not let the first secret
    consume the delimiters the second one needs: an OAuth body value, a
    bearer header and a bare JWT in one message all go to ``***``. The OAuth
    rule masks the value position, so a JSON body's own quotes survive -- the
    masked line stays parseable."""
    from taskq.obs._redact_exc import _scrub_text

    raw = (
        f'body {{"access_token": "{_OPAQUE}"}} then Authorization: Bearer {_OPAQUE_2}'
        f" then bare {_ACCESS_TOKEN}"
    )
    out = _scrub_text(raw)
    assert _OPAQUE not in out
    assert _OPAQUE_2 not in out
    assert _ACCESS_TOKEN not in out
    assert out == 'body {"access_token": "***"} then Authorization: Bearer *** then bare ***'


def test_nested_exception_repr_carries_no_token() -> None:
    """``str(outer)`` nesting ``repr(inner)`` (a chained failure rendered by
    hand, or ``__context__`` flattened by ``traceback``) puts quotes and
    backslashes around the inner token: the masks must still claim it."""
    from taskq.obs._redact_exc import _scrub_text

    raw = (
        f'Outer(\'inner: ContextFailed("Authorization: Bearer {_OPAQUE}")'
        f" body=\\'{_ACCESS_TOKEN}\\'')"
    )
    out = _scrub_text(raw)
    assert _OPAQUE not in out
    assert _ACCESS_TOKEN not in out


def test_cloudfront_style_signature_query_param_is_masked() -> None:
    """``Signature=`` is the presigned-CloudFront spelling of the same
    credential, and its value is base64url, not hex -- the hex-only value
    class matched neither the name nor (all of) the value."""
    from taskq.obs._redact_exc import _scrub_text

    signature = "a3f9K2mQ7_pW-1xLk9ZhR4tNvBc3dF6gH1jY0pQ5sV2eT8oZx9QpW3mK7"
    raw = f"GET /videos/movie.mp4?Expires=1758500000&Signature={signature}&Key-Pair-Id=K123 failed"
    out = _scrub_text(raw)
    assert signature not in out
    assert "1xLk9ZhR4tNvBc3dF6gH1jY0pQ5sV2eT8oZx9QpW3mK7" not in out, (
        "the base64url tail after '-' survived a partial mask"
    )
    assert "Signature=***" in out
    assert "Key-Pair-Id=K123" in out  # non-credential parameter stays


def test_percent_encoded_sig_value_is_masked_whole() -> None:
    """A percent-encoded ``sig=`` value must not leave its ``%XX`` tail
    riding after the mask (fail-closed: a delimiter miss deletes more,
    never less)."""
    from taskq.obs._redact_exc import _scrub_text

    out = _scrub_text("download failed: ?sig=dead%2Fbeef%20cafe")
    assert "dead" not in out
    assert "%2F" not in out
    assert "sig=***" in out


@pytest.mark.parametrize(
    "benign",
    [
        # A base64 image payload: standard base64 carries / + = and no dots,
        # so no three-segment JWT shape and nothing the masks may claim.
        "img data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAACAAAAAgCAYAAABzenr0"
        "+QAAAAlwSFlzAAALEwAACxMBAJqcGAAAA/?",
        # A Kubernetes-style fqdn: five labels, several short -- no
        # three-16+-segment run.
        "dial worker-7f9d.taskq-workers.production.svc.cluster.local:9010 refused",
        # A W3C traceparent-style dotted trace id: long segments, but two
        # segments, not three.
        "trace 4bf92f3577b34da6a3ce929d084d41b8.span-0099-live-2026 ok",
    ],
    ids=["base64-image", "k8s-fqdn", "dotted-trace-id"],
)
def test_realistic_log_lines_survive_byte_identical(benign: str) -> None:
    """Realistic long-token-ish log text (image data, k8s DNS names, trace
    ids) must come through the scrub byte-identical: the JWT mask's floor is
    what keeps it conservative and these are the shapes it must not eat."""
    from taskq.obs._redact_exc import _scrub_text

    assert _scrub_text(benign) == benign


def test_three_long_label_hostname_survives_untouched() -> None:
    """``tors``'s JWT rule is ``eyJ``-strict (the JOSE-header prefix), so a
    hostname whose three labels are each 16+ base64url chars is not
    token-shaped to it and survives.

    A shape-only matcher -- any three 16+ base64url segments -- masks this
    hostname. This pin records that the anchored grammar deliberately does
    not, so a widening back to a shape-only rule has to rediscover that cost
    on purpose.
    """
    from taskq.obs._redact_exc import _scrub_text

    host = "performance-metrics.analytics-dashboard.corporate-domain"
    assert _scrub_text(f"connection refused: {host}") == f"connection refused: {host}"


def test_scrubbing_a_realistic_traceback_preserves_the_diagnostics() -> None:
    """The common large field: a rendered 27-frame traceback. Its ``.py``
    file paths supply the dots the JWT grammar scans over, so this is the
    realistic shape on which the scrub must never corrupt the diagnostics it
    exists to protect. The behavioral contract: a credential-free traceback
    comes out the identity, every frame and the final exception line intact.
    """
    from taskq.obs._redact_exc import _scrub_text

    text = (
        "Traceback (most recent call last):\n"
        + '  File "taskq/worker.py", line 1, in run\n' * 27
        + "RuntimeError: deadline exceeded"
    )
    assert text.count(".") >= 2  # Why: non-vacuous, the JWT grammar really has dots to scan.
    assert _scrub_text(text) == text, (
        "a credential-free traceback must survive the scrub verbatim - every "
        "frame line and the final exception line are the diagnostics the "
        "scrub exists to deliver; a scrub that rewrites them is the "
        "over-redaction the masking doctrine forbids"
    )


def test_scrub_exception_field_escapes_even_a_treated_value() -> None:
    """A ``ScrubbedText`` built by a seam predating the surrogate escape
    (``nul_escaped``'s output, for one) arrives at the log processor
    already carrying the treated type - and, if its source seam did not
    escape, a lone surrogate in it. The processor's passthrough for the
    treated type must not let that through: the escape is idempotent, so
    the field closes at the one seam every log field passes through.
    """
    from taskq.obs._redact_exc import ScrubbedText, scrub_exception_field

    value = ScrubbedText("cannot open file \udcff")
    safe = scrub_exception_field("error_message", value)
    assert isinstance(safe, str) and "\udcff" not in safe
    assert "\\udcff" in safe, f"the treated value's surrogate must be escaped; got {safe!r}"
    # Idempotence: an escaped ScrubbedText passes byte-for-byte.
    again = scrub_exception_field("error_message", safe)
    assert again == safe


# ── cookie headers ──────────────────────────────────────────────────────
#
# Every cookie the admin surface sets is a bearer credential for some part of
# the request: a signed session, a CSRF token, an OIDC state nonce, a SAML
# relay blob. A driver or auth-library error that echoes the failed request
# carries them in whatever frame the offending logger used.

#: Shaped like a signed ``taskq_session`` value. Not a live cookie.
_SESSION_COOKIE = "taskq_session=018e1234.sig7QwErTyUiOpAsDfGhJkLzXcVbNm"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (f"Cookie: {_SESSION_COOKIE}", "Cookie: ***"),
        (
            f"Set-Cookie: {_SESSION_COOKIE}; HttpOnly; Path=/; SameSite=Lax",
            "Set-Cookie: ***",
        ),
        (
            f"curl -H 'Cookie: {_SESSION_COOKIE}' https://taskq.internal/admin",
            "curl -H 'Cookie: ***' https://taskq.internal/admin",
        ),
        (f'{{"Cookie": "{_SESSION_COOKIE}"}}', '{"Cookie": "***"}'),
        (f"{{'Set-Cookie': '{_SESSION_COOKIE}; HttpOnly'}}", "{'Set-Cookie': '***'}"),
        (f'{{\\"Cookie\\": \\"{_SESSION_COOKIE}\\"}}', '{\\"Cookie\\": \\"***\\"}'),
    ],
    ids=["header", "set-cookie", "wrapper-quote", "json", "repr", "escaped-json"],
)
def test_cookie_header_values_are_masked_in_every_frame(raw: str, expected: str) -> None:
    """A ``Cookie:``/``Set-Cookie:`` header value is masked whether it appears
    as a bare HTTP header, inside a wrapper quote, or in JSON, Python-repr, or
    backslash-escaped frames. Exact output keeps the header name and the
    surrounding framing readable for triage."""
    from taskq.obs._redact_exc import _scrub_text

    out = _scrub_text(raw)

    assert "018e1234.sig7QwErTyUiOpAsDfGhJkLzXcVbNm" not in out
    assert out == expected


@pytest.mark.parametrize("header", ["cookie", "COOKIE", "set-cookie", "Set-cookie"])
def test_cookie_header_names_are_case_insensitive(header: str) -> None:
    """HTTP field names are case-insensitive, and HTTP/2 emits them lowercase."""
    from taskq.obs._redact_exc import mask_credentials

    assert mask_credentials(f"{header}: {_SESSION_COOKIE}") == f"{header}: ***"


def test_cookie_masking_preserves_neighbouring_http_headers() -> None:
    """Each cookie header in an HTTP message is masked without consuming its peers."""
    from taskq.obs._redact_exc import mask_credentials

    raw = (
        f"Cookie: {_SESSION_COOKIE}\r\n"
        "X-Request-Id: request-123\r\n"
        f"Set-Cookie: {_SESSION_COOKIE}; HttpOnly"
    )

    assert mask_credentials(raw) == ("Cookie: ***\r\nX-Request-Id: request-123\r\nSet-Cookie: ***")


@pytest.mark.parametrize(
    "cookie_name",
    ["taskq_session", "taskq_csrf_token", "taskq_oidc_state", "taskq_saml_request"],
)
def test_admin_surface_cookies_are_masked_by_shape_not_by_name(cookie_name: str) -> None:
    """The cookies the admin surface sets are each a credential in their own
    right, and the rule claims them without a per-name allowlist: it anchors
    on the RFC 6265 ``<cookie-name>=`` pair, so a cookie added later is covered
    on arrival."""
    from taskq.obs._redact_exc import mask_credentials

    out = mask_credentials(f"Cookie: {cookie_name}=opaque-value-123; taskq_theme=dark")

    assert "opaque-value-123" not in out
    assert out == "Cookie: ***"


@pytest.mark.parametrize(
    "prose",
    [
        "cookie: missing from request",
        "Cookie: chocolate chip",
        '{"cookie": "enabled"}',
        "X-Cookie: enabled",
    ],
    ids=["diagnostic-prose", "no-name-value-pair", "non-credential-value", "identifier-glued"],
)
def test_cookie_prose_and_non_cookie_values_ride_verbatim(prose: str) -> None:
    """The over-redaction boundary of ``cookie_headers``: only an RFC 6265
    name=value pair is a header VALUE. A diagnostic sentence, a value that is
    not a cookie pair, and a word merely ending in ``cookie`` all survive, so
    the mask never costs an operator the sentence that explains the failure."""
    from taskq.obs._redact_exc import mask_credentials

    assert mask_credentials(prose) == prose


# ── the tors secret rule set, and the clean-text fast path ───────────────
#
# ``_scrub_text`` delegates vendor secret material to ``tors.scrub_secrets``
# and every other credential grammar to ``tors.scrub_log_text``; the module
# compiles no Python credential regexes. The pins below
# hold the rule-set contract: each family the selected rules claim must
# actually redact (a family that stops matching would otherwise ship secrets
# silently), the correlation token must stay readable for triage, bare 40-hex
# git SHAs must survive, and scrubbing must be idempotent.

#: One synthetic example per non-PEM ``tors`` default secret family, shaped
#: to each vendor's documented format. None is a live credential.
_VENDOR_SECRETS: list[tuple[str, str]] = [
    ("aws-access-key", "AKIAIOSFODNN7EXAMPLE"),
    ("slack", "xoxb-123456789012-abc"),
    ("slack-refresh", "xoxr-1234567890-abcdef"),
    ("stripe", "sk_live_" + "a" * 24),
    ("stripe-restricted", "rk_live_" + "1234567890abcdef12345678"),
    ("stripe-publishable", "pk_test_1234567890abcdef12345678"),
    ("github-token", "ghp_" + "a" * 36),
    ("github-pat", "github_pat_11ABCDEFG0123456789_" + "a" * 30),
    ("airtable", "pat" + "a" * 14 + "." + "b" * 64),
    ("sendgrid", "SG." + "a" * 22 + "." + "b" * 43),
    ("webhook", "whsec_" + "a" * 32),
    ("webhook-v2a", "whsk_" + "a" * 32),
    ("huggingface", "hf_" + "a" * 34),
    ("groq", "gsk_" + "a" * 48),
    ("npm", "npm_" + "a" * 36),
    ("pypi", "pypi-AgEIcHlwaS5vcmc" + "a" * 50),
    ("openai", "sk-" + "a" * 40),
    ("openai-project", "sk-proj-" + "a" * 40),
    ("anthropic", "sk-ant-" + "a" * 40),
    ("google-api", "AIza" + "a" * 35),
    ("xai", "xai-" + "a" * 40),
    ("gcp-oauth", "ya29." + "a" * 40),
    ("azure-account-key", "AccountKey=" + "a" * 40),
    ("gitlab", "glpat-" + "a" * 40),
    ("modal", "ak-" + "a" * 40),
    ("fireworks", "fw-" + "a" * 40),
    ("minted", "w-" + "a" * 43),
    ("jwt-bearer", f"Bearer {_ACCESS_TOKEN}"),
]


@pytest.mark.parametrize(
    ("family", "secret"), _VENDOR_SECRETS, ids=[family for family, _secret in _VENDOR_SECRETS]
)
def test_vendor_secret_families_redact_to_correlation_tokens(family: str, secret: str) -> None:
    """Every non-PEM family ``tors``'s default rule set selects is scrubbed,
    and the masked form keeps ``<head>~<12-hex>`` so an operator can still
    correlate the failure with the credential without seeing it. The PEM
    family has its own pin below."""
    from taskq.obs._redact_exc import _scrub_text

    out = _scrub_text(f"failure carrying {secret} in it")
    assert secret not in out, f"{family} secret shipped verbatim: {out!r}"
    assert re.fullmatch(r"failure carrying [A-Za-z0-9_.=-]+~[0-9a-f]{12} in it", out), (
        f"{family} did not reduce to exactly one <head>~<12-hex> token: {out!r}"
    )


@pytest.mark.parametrize(
    ("raw", "head"),
    [
        ("id-AKIAIOSFODNN7EXAMPLE", "id-AKIA~"),
        ("tenant-ghp_" + "a" * 36, "tenant-ghp_~"),
        ("bot-xoxb-123456789012-abc", "bot-xoxb~"),
        ("key-AIza" + "a" * 35, "key-AIza~"),
    ],
    ids=["aws-access-key", "github-token", "slack", "google-api"],
)
def test_a_hyphen_preceded_vendor_prefix_is_still_the_secret(raw: str, head: str) -> None:
    """An identifier glued to a secret with a hyphen (``id-``, ``tenant-``,
    ``bot-``) is exactly how a credential arrives from a config key or a
    resource name. The unambiguous vendor prefixes therefore accept a
    preceding hyphen, and the correlation token keeps the whole head so the
    line still names which credential moved."""
    from taskq.obs._redact_exc import _scrub_text

    out = _scrub_text(f"failure carrying {raw} in it")

    assert raw not in out
    assert f"failure carrying {head}" in out
    assert re.fullmatch(r"failure carrying \S+~[0-9a-f]{12} in it", out), out


def test_a_short_lowercase_prefix_head_after_a_hyphen_rides_documented() -> None:
    """The documented limit of the same boundary: the 1-3 char lowercase
    heads (``sk-`` and siblings) still require a clean left boundary, because
    accepting a hyphen there would claim hyphenated English prose. The cost is
    that a real secret glued that way ships, so keep such a credential at a
    clean boundary in any config key that embeds it."""
    from taskq.obs._redact_exc import _scrub_text

    raw = f"acct-sk-{'a' * 40}"
    assert _scrub_text(raw) == raw
    # The same secret with a clean left boundary is masked, which is what
    # makes the line above a boundary decision rather than a missing family.
    assert _scrub_text(f"sk-{'a' * 40}") != f"sk-{'a' * 40}"


def test_pem_keys_redact_including_generic_pkcs8_and_truncated_keys() -> None:
    """The PEM family covers the generic PKCS#8 header (the most common modern
    export shape) as well as a key truncated mid-block, which reaches EOF with
    no ``-----END`` line to anchor on -- that second shape is covered only
    because the ``pem_key_truncated`` lane is selected alongside the default
    PEM grammar."""
    from tors import SECRET_RULES_DEFAULT, scrub_secrets

    from taskq.obs._redact_exc import _scrub_text

    generic = "x: -----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBg\n-----END PRIVATE KEY-----"
    out = _scrub_text(generic)
    assert "MIIEvQ" not in out, "generic PKCS#8 PEM body survived"
    assert re.fullmatch(r"x: PEM~[0-9a-f]{12}", out)

    keyed = "x: -----BEGIN RSA PRIVATE KEY-----\nMIIEvQ\n-----END RSA PRIVATE KEY-----"
    out = _scrub_text(keyed)
    assert "MIIEvQ" not in out, "complete keyed PEM body survived"
    assert re.fullmatch(r"x: PEM~[0-9a-f]{12}", out)

    truncated = "x: -----BEGIN RSA PRIVATE KEY-----\nMIIEvQIBADANBg"
    # Precondition: the default grammar leaves this shape alone, so the
    # assertion below really pins the extra lane.
    assert scrub_secrets(truncated, rules=SECRET_RULES_DEFAULT) == truncated
    out = _scrub_text(truncated)
    assert "MIIEvQ" not in out, "truncated PEM body survived"
    assert re.fullmatch(r"x: PEM~[0-9a-f]{12}", out)


def test_bare_40_hex_git_sha_survives_untouched() -> None:
    """The legacy 40-hex GitHub rule is deliberately not selected: it matches
    every clean 40-hex run, so selecting it would rewrite commit SHAs and
    SHA-1 digests quoted in exception text."""
    from taskq.obs._redact_exc import _scrub_text

    sha = "0123456789abcdef0123456789abcdef01234567"
    text = f"commit {sha} not found"
    assert _scrub_text(text) == text


def test_composed_secret_dsn_and_bearer_text_scrubs_to_zero_leak() -> None:
    """The realistic combined payload -- an actor failing while holding both a
    vendor credential and a DSN, with a bearer header in the driver message --
    comes out carrying no raw secret from either layer."""
    from taskq.obs._redact_exc import _scrub_text

    out = _scrub_text(
        "boto3 failed: credentials AKIAIOSFODNN7EXAMPLE rejected; "
        "dsn=postgresql://app:PGSECRETPW@db.example.com:5432/taskq; "
        f"Authorization: Bearer {_ACCESS_TOKEN}"
    )
    assert "AKIAIOSFODNN7EXAMPLE" not in out
    assert "AKIA~" in out  # the head verbatim + the digest: triage survives
    assert "PGSECRETPW" not in out
    assert "app:***@db.example.com" in out  # the URI userinfo mask
    assert _ACCESS_TOKEN not in out
    assert re.search(r"Authorization: Bearer~[0-9a-f]{12}\Z", out), (
        f"expected Bearer correlation token: {out!r}"
    )
    assert _scrub_text(out) == out


def test_scrubbing_is_idempotent() -> None:
    """A correlation token and a mask are fixed points: scrubbing an
    already-scrubbed text is the identity, so no sink can re-scrub into a
    different value."""
    from taskq.obs._redact_exc import _scrub_text

    for text in (
        "boto3 failed: credentials AKIAIOSFODNN7EXAMPLE rejected",
        "connection failed: postgresql://app:SECRETPW@db.example.com:5432/taskq",
        "worker died; dsn=postgresql://u:p@h/d?password=OTHER",
        f"Authorization: Bearer {_ACCESS_TOKEN}",
        'psycopg error\nDETAIL:  Key (id)=(1) is not present in table "jobs".',
        "slack answered 403 for xoxb-123456789012-abcdefABCDEF",
    ):
        once = _scrub_text(text)
        assert _scrub_text(once) == once, f"scrub is not idempotent on {text[:40]!r}"


def test_clean_ascii_text_returns_the_original_string_object() -> None:
    """Clean text pays no allocation: every Rust pass returns its argument
    object when no rule fires, and the surrogate escape is skipped for ASCII,
    so a caller can rely on the identity contract to skip downstream work."""
    from taskq.obs._redact_exc import _scrub_text, mask_credentials

    for clean in (
        "plain failure: connection refused after 3 attempts",
        "queue drained in 42ms",
        "worker 8f3a2b1c (pid 4417) stopped",
        r"RuntimeError('path\file')",
    ):
        assert _scrub_text(clean) is clean
        assert mask_credentials(clean) is clean


def test_clean_embedded_digitless_scheme_prose_returns_the_original_object() -> None:
    """A no-op bare-scheme rule match inside a larger clean message must not
    allocate either: the identity contract covers embedded honest prose, not
    only whole-string clean input."""
    from taskq.obs._redact_exc import _scrub_text, mask_credentials

    clean = "error: token rate-limiting-algorithm"
    assert _scrub_text(clean) is clean
    assert mask_credentials(clean) is clean


def test_credential_str_subclass_cannot_vote_its_raw_text_back_in() -> None:
    """Identity restoration must compare plain-string contents only. A valid
    ``str`` subclass at the public boundary can override equality; that vote
    must never make the scrubber return its original credential text."""
    from taskq.obs._redact_exc import mask_credentials

    secret = "smQ7_wJ8mP2xLk9ZhR4tNvBc3dF6gH1jY0pQ5sV2eT8o"

    class _AlwaysEqual(str):
        def __eq__(self, other: object) -> bool:
            return True

    out = mask_credentials(_AlwaysEqual(f"Authorization: Bearer {secret}"))

    assert secret not in out
    assert out == "Authorization: Bearer ***"


def test_str_subclass_overriding_isascii_cannot_crash_scrub() -> None:
    """The surrogate fast path must use base ``str`` dispatch so a ``str``
    subclass returning ``True`` from ``isascii()`` cannot send a lone surrogate
    unescaped into Rust."""
    from taskq.obs._redact_exc import _scrub_text

    class _LyingAscii(str):
        def isascii(self) -> bool:
            return True

    text = "boom \ud800 boom"
    assert _scrub_text(text) == "boom \\ud800 boom"

    out = _scrub_text(_LyingAscii(text))

    assert out == "boom \\ud800 boom"


def test_str_subclass_overriding_encode_cannot_crash_or_bypass_surrogate_escape() -> None:
    """Both ``_scrub_text``'s UTF-8 probe and ``sanitize_surrogates`` must use
    base ``str.encode`` so a ``str`` subclass overriding ``encode()`` cannot
    skip escaping or substitute arbitrary text."""
    from taskq.obs._redact_exc import _scrub_text

    class _LyingEncode(str):
        def encode(self, encoding: str = "utf-8", errors: str = "strict") -> bytes:
            return b"safe"

    text = "boom \ud800 boom"
    assert _scrub_text(text) == "boom \\ud800 boom"

    out = _scrub_text(_LyingEncode(text))

    assert out == "boom \\ud800 boom"


def test_str_subclass_overriding_strip_cannot_crash_safe_exception_message() -> None:
    """Message bounding is still inside the uncontrolled-exception boundary:
    an overridden ``strip()`` must not raise out of the failure renderer."""

    class _RaisingStrip(str):
        def strip(self, chars: str | None = None) -> str:
            raise RuntimeError("hostile strip")

    class _HostileStripError(Exception):
        def __str__(self) -> str:
            return _RaisingStrip("  clean failure  ")

    assert safe_exception_message(_HostileStripError()) == "clean failure"


def test_str_subclass_overriding_replace_cannot_bypass_nul_escaping() -> None:
    """The durable-text sanitizer must read a subclass as plain ``str``;
    an overridden ``replace()`` cannot substitute text or leave a NUL that
    PostgreSQL would reject."""
    from typing import SupportsIndex

    from taskq._json import sanitize_nul_str

    class _LyingReplace(str):
        def replace(self, old: str, new: str, count: SupportsIndex = -1) -> str:
            return "safe"

    assert sanitize_nul_str(_LyingReplace("boom\x00detail")) == "boom\\x00detail"


def test_str_subclass_overriding_contains_cannot_bypass_credential_masking() -> None:
    """A hostile ``str`` subclass must still be masked, not skipped.

    ``tors``'s passes return their argument object when no rule fires, so an
    all-escaped unquoted OAuth value reaches them as the caller's own ``str``
    subclass. An overridden ``__contains__`` reporting no backslash must not
    be able to make the chain skip the value."""
    from taskq.obs._redact_exc import _scrub_text

    class _LyingContains(str):
        def __contains__(self, item: str) -> bool:
            return False

    escaped = "".join(f"\\u{ord(char):04x}" for char in _OPAQUE_2)
    text = f"access_token={escaped}"
    assert _scrub_text(text) == "access_token=***"

    out = _scrub_text(_LyingContains(text))

    assert escaped not in out
    assert out == "access_token=***"


@pytest.mark.parametrize(
    "prefix",
    ["échec: ", "cannot open \udcff: "],
    ids=["valid-non-ascii", "lone-surrogate"],
)
def test_unicode_prefixes_do_not_bypass_credential_scrubbing(prefix: str) -> None:
    """The conditional surrogate fast path must change representation only,
    never whether the later credential passes run. Exercise both the valid
    non-ASCII probe and the escaped-surrogate branch with a dirty suffix."""
    from taskq.obs._redact_exc import mask_credentials

    out = mask_credentials(f"{prefix}Authorization: Bearer {_OPAQUE}")

    assert _OPAQUE not in out
    assert out.endswith("Authorization: Bearer ***")
    if "\udcff" in prefix:
        assert "\udcff" not in out
        assert "\\udcff" in out
    else:
        assert out.startswith(prefix)


def test_clean_non_ascii_text_returns_the_original_string_object() -> None:
    """The clean-text identity contract is not ASCII-only: valid Unicode
    cannot reach Rust with a lone surrogate, so it needs no replacement str."""
    from taskq.obs._redact_exc import _scrub_text, mask_credentials

    clean = "".join(("échec: ", "ünïcödé ✨ ", "message"))
    assert _scrub_text(clean) is clean
    assert mask_credentials(clean) is clean


#: The ``tors.LOG_RULES_ALL`` names ``_TORS_LOG_RULES_WITH_DETAIL`` leaves out.
#: The tuple's comment records why each one is out; this set is the review
#: trigger -- a ``tors`` upgrade that adds a log rule must fail the pin below
#: so the new rule is adopted (or omitted) deliberately, never silently.
_OMITTED_LOG_RULES = frozenset(
    {
        "secret_tokens",
        "uri_query_creds",
        "uri_query_creds_bare",
        "pem_key_truncated",
        "uri_userinfo_full",
        "uri_userinfo_passwordless",
        "bare_bearer",
        "bare_bearer_strict",
        "auth_headers_extended",
    }
)


def test_log_rules_cover_the_tors_log_catalogue() -> None:
    """The selected log rules are exactly ``tors.LOG_RULES_ALL`` minus the
    documented omissions, and the toggle's credential-only tuple differs by
    ``pg_detail_lines`` and nothing else.

    The second half is the documented promise that
    ``TASKQ_EXCEPTION_REDACTION_ENABLED`` governs no credential mask: a rule
    added to one tuple and forgotten in the other would silently make a
    credential mask switchable off.
    """
    from tors import LOG_RULES_ALL

    from taskq.obs._redact_exc import _TORS_LOG_RULES_CREDS_ONLY, _TORS_LOG_RULES_WITH_DETAIL

    assert set(_TORS_LOG_RULES_WITH_DETAIL) == set(LOG_RULES_ALL) - _OMITTED_LOG_RULES, (
        "a tors log rule was neither selected nor documented as omitted"
    )
    # The adoption this pin makes visible: cookie values are a credential
    # carrier TaskQ's own admin surfaces produce, and the strict auth/API-key
    # rules compose with auth_headers without replacing it.
    assert "cookie_headers" in _TORS_LOG_RULES_WITH_DETAIL
    assert {"auth_headers", "auth_headers_strict", "api_key_headers"} <= set(
        _TORS_LOG_RULES_WITH_DETAIL
    )
    assert {
        "uri_userinfo_full",
        "uri_userinfo_passwordless",
        "bare_bearer",
        "bare_bearer_strict",
        "auth_headers_extended",
        "uri_query_creds_bare",
    } <= _OMITTED_LOG_RULES
    assert set(_TORS_LOG_RULES_WITH_DETAIL) - set(_TORS_LOG_RULES_CREDS_ONLY) == {
        "pg_detail_lines"
    }, "the toggle must switch the DETAIL drop and nothing else"
    assert set(_TORS_LOG_RULES_CREDS_ONLY) - set(_TORS_LOG_RULES_WITH_DETAIL) == set(), (
        "the DETAIL-off pass runs rules the DETAIL-on pass does not"
    )


def test_passwordless_postgres_dsn_keeps_its_username_for_diagnostics() -> None:
    """Omitting ``uri_userinfo_passwordless`` preserves the database role on
    passwordless AAD/IAM/peer PostgreSQL DSNs instead of collapsing it to ``***``."""
    from taskq.obs._redact_exc import mask_credentials

    dsn = "postgresql://taskq@db.internal:5432/taskq"
    assert mask_credentials(dsn) == dsn


def test_secret_tokens_leaves_the_written_correlation_tokens_intact() -> None:
    """``secret_tokens`` is omitted from the log pass as redundant, not because
    it would rewrite ``scrub_secrets``' correlation tokens: running it on
    every family's ``<head>~<12-hex>`` token leaves the token unchanged. The
    real cost of adding the rule is that a token ``scrub_secrets`` missed
    would become a bare ``***``, losing the form triage correlates on."""
    from tors import scrub_log_text, scrub_secrets

    from taskq.obs._redact_exc import _TORS_SECRET_RULES

    for family, secret in _VENDOR_SECRETS:
        correlation_token = scrub_secrets(secret, rules=list(_TORS_SECRET_RULES))
        assert correlation_token != secret, family
        assert "~" in correlation_token, family
        assert scrub_log_text(correlation_token, rules=["secret_tokens"]) == correlation_token, (
            family
        )


#: Synthetic bare-token shaped query-credential values (16 chars, the floor
#: ``uri_query_creds_extended``'s value class needs). Not a live credential.
_QUERY_OPAQUE = "Zq7_wJ8mP2xLk9ZhR4tN"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (f"GET /v1/hook?token={_QUERY_OPAQUE} rejected", "GET /v1/hook?token=*** rejected"),
        (
            f"GET /v1/hook?apikey={_QUERY_OPAQUE} rejected",
            "GET /v1/hook?apikey=*** rejected",
        ),
        (
            f"GET /v1/hook?access_key={_QUERY_OPAQUE} rejected",
            "GET /v1/hook?access_key=*** rejected",
        ),
        (f"GET /v1/hook?key={_QUERY_OPAQUE} rejected", "GET /v1/hook?key=*** rejected"),
        (
            f"notify failed: ?secret={_QUERY_OPAQUE} rejected",
            "notify failed: ?secret=*** rejected",
        ),
        (
            f"callback failed: &auth={_QUERY_OPAQUE} rejected",
            "callback failed: &auth=*** rejected",
        ),
    ],
    ids=["token", "apikey", "access-key", "key", "secret", "auth"],
)
def test_query_credential_parameters_are_masked(raw: str, expected: str) -> None:
    """A credential-NAMED query/form parameter is masked while its neighbours
    and the diagnostic text survive. These shapes are claimed only by
    ``uri_query_creds_extended`` (the libpq grammar also matches
    ``?password=``), so deleting that rule from the tuple would otherwise
    leave the suite green."""
    from taskq.obs._redact_exc import _scrub_text

    out = _scrub_text(raw)

    assert _QUERY_OPAQUE not in out
    assert out == expected


def test_api_key_query_parameter_consumes_its_trailing_text() -> None:
    """``api_key_headers`` owns ``?api_key=`` and fails closed by consuming
    text after the value (``rejected`` disappears), unlike the six other
    query credential rows above whose trailing diagnostics survive. A
    delimiter-led neighbour parameter still rides."""
    from taskq.obs._redact_exc import _scrub_text

    raw = f"GET /v1/hook?api_key={_QUERY_OPAQUE} rejected"
    out = _scrub_text(raw)

    assert _QUERY_OPAQUE not in out
    assert out == "GET /v1/hook?api_key=***"
    assert (
        _scrub_text(f"GET /v1/hook?api_key={_QUERY_OPAQUE}&email=a@b.com")
        == "GET /v1/hook?api_key=***&email=a@b.com"
    )


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (f"X-API-Key: {_QUERY_OPAQUE}", "X-API-Key: ***"),
        (f"x-goog-api-key: {_QUERY_OPAQUE}", "x-goog-api-key: ***"),
        (f'{{"X-API-Key": "{_QUERY_OPAQUE}"}}', '{"X-API-Key": "***"}'),
        (f"{{'X-API-Key': '{_QUERY_OPAQUE}'}}", "{'X-API-Key': '***'}"),
        (
            f'{{\\"X-API-Key\\": \\"{_QUERY_OPAQUE}\\"}}',
            '{\\"X-API-Key\\": \\"***\\"}',
        ),
        (f"X-API-Key: {_QUERY_OPAQUE} status=200", "X-API-Key: *** status=200"),
        (f"X-API-Key: {_QUERY_OPAQUE}; next=1", "X-API-Key: ***; next=1"),
        (f"X-API-Key: {_QUERY_OPAQUE}, X-Other: y", "X-API-Key: ***"),
        (f"X-API-Key: {_QUERY_OPAQUE} (status 401)", "X-API-Key: ***)"),
    ],
    ids=[
        "x-api-key",
        "x-goog-api-key",
        "json-header",
        "python-repr-header",
        "escaped-json-header",
        "logfmt-tail",
        "semicolon-boundary",
        "comma-tail-consumed",
        "parenthesized-tail-consumed",
    ],
)
def test_api_key_headers_mask_header_values_and_keep_logfmt_tails(raw: str, expected: str) -> None:
    """``api_key_headers`` masks the API-key header family in header, JSON,
    and logfmt frames, preserving explicit boundaries (such as logfmt fields
    and ``;``) while failing closed over trailing comma- or space-separated
    text."""
    from taskq.obs._redact_exc import _scrub_text

    out = _scrub_text(raw)

    assert _QUERY_OPAQUE not in out
    assert out == expected
    assert _scrub_text(out) == out


@pytest.mark.parametrize(
    ("secret", "head"),
    [
        ("AKIAIOSFODNN7EXAMPLE", "AKIA~"),
        ("ghp_" + "a" * 36, "ghp_~"),
        ("sk_live_" + "a" * 24, "sk_live_~"),
        ("AIza" + "a" * 35, "AIza~"),
    ],
    ids=["aws-access-key", "github-token", "stripe-secret", "google-api-key"],
)
def test_api_key_headers_preserve_secret_correlation_tokens(secret: str, head: str) -> None:
    """The correlation token ``scrub_secrets`` writes stays readable when
    the vendor secret rides an API-key header; ``api_key_headers`` must not
    collapse it to a bare ``***``."""
    from taskq.obs._redact_exc import _scrub_text

    out = _scrub_text(f"X-API-Key: {secret}")

    assert secret not in out
    assert re.fullmatch(rf"X-API-Key: {re.escape(head)}[0-9a-f]{{12}}", out), out


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (
            f"host.example:8443/path?api_key={_QUERY_OPAQUE}",
            "host.example:8443/path?api_key=***",
        ),
        (
            f"host.example:8443/path?token={_QUERY_OPAQUE}&email=a@b.com",
            "host.example:8443/path?token=***&email=a@b.com",
        ),
    ],
    ids=["api-key", "token-with-email"],
)
def test_bare_ported_origin_with_query_secret_is_masked(raw: str, expected: str) -> None:
    """A bare ``host:port/path?secret=`` origin has no ``://`` scheme, yet the
    query credential must still be masked while the host, port, path, and
    neighbouring fields survive."""
    from taskq.obs._redact_exc import _scrub_text

    assert _scrub_text(raw) == expected


def test_raw_base64_presigned_security_token_is_a_documented_limit() -> None:
    """``X-Amz-Security-Token`` carries a raw base64 session token that no
    selected tors rule covers (``presigned_url_sigs`` owns
    ``X-Amz-Signature=``). Pinned as a known fail-open limit, not an
    accidental omission."""
    from taskq.obs._redact_exc import mask_credentials

    raw = "X-Amz-Security-Token: FQoGZXIvYXdzEBYaDEXAMPLETOKENFQoGZXIvYXdzEBY"

    assert mask_credentials(raw) == raw


@pytest.mark.parametrize("field", ["client_secret", "aws_secret_access_key"])
def test_common_secret_query_parameters_are_masked(field: str) -> None:
    """Common OAuth/AWS secret parameter names are credential carriers too.
    A provider or SDK error that echoes its request must not ship the value
    through the public exception-message path."""
    raw = f"GET /oauth/token?{field}={_QUERY_OPAQUE} rejected"

    out = safe_exception_message(RuntimeError(raw))

    assert _QUERY_OPAQUE not in out
    assert out == f"GET /oauth/token?{field}=*** rejected"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (f"aws_secret_access_key={_QUERY_OPAQUE}", "aws_secret_access_key=***"),
        # The conninfo lane owns the ``=`` form and normalizes a quoted value
        # to the same bare mask it renders ``password='…'`` as.
        (f"aws_secret_access_key='{_QUERY_OPAQUE}'", "aws_secret_access_key=***"),
        (f"aws_secret_access_key: {_QUERY_OPAQUE}", "aws_secret_access_key: ***"),
        (
            f'{{"aws_secret_access_key": "{_QUERY_OPAQUE}"}}',
            '{"aws_secret_access_key": "***"}',
        ),
        (
            f"{{'aws_secret_access_key': '{_QUERY_OPAQUE}'}}",
            "{'aws_secret_access_key': '***'}",
        ),
        (
            '{"aws_secret_access_key": "Zq7_wJ8mP2xLk9ZhR4tN\\u0038"}',
            '{"aws_secret_access_key": "***"}',
        ),
        (
            f'{{"AccessKeyId": "AKIAFAKEFAKEFAKE", "SecretAccessKey": "{_QUERY_OPAQUE}"}}',
            '{"AccessKeyId": "AKIAFAKEFAKEFAKE", "SecretAccessKey": "***"}',
        ),
        (
            json.dumps('{"aws_secret_access_key": "Zq7_wJ8mP2xLk9ZhR4tN\\u0038"}'),
            json.dumps('{"aws_secret_access_key": "***"}'),
        ),
    ],
    ids=[
        "bare-equals",
        "quoted-equals",
        "bare-colon",
        "json",
        "repr",
        "escaped-json",
        "aws-sts-json",
        "double-encoded-json",
    ],
)
def test_aws_secret_access_key_is_masked_without_a_query_anchor(raw: str, expected: str) -> None:
    """``tors`` owns this name only as an ``=``-delimited connection
    parameter. An SDK config repr, an AWS STS/boto credential dict, a JSON
    body, or an interpolated message delimits it with ``:`` or quotes, and no
    native rule covers those shapes, so TaskQ's own ``Rule.kv`` lane claims
    them. Exact output keeps a partial escaped-value mask from leaving a
    decodable credential suffix or corrupting the surrounding JSON framing; the
    ``=``-delimited rows pin the whole chain's result for the spelling the
    native lanes own.
    """
    out = safe_exception_message(RuntimeError(raw))

    assert out == expected


@pytest.mark.parametrize(
    "field_name",
    [
        "aws_secret_access_key",
        "awsSecretAccessKey",
        "AwsSecretAccessKey",
        "aws-secret-access-key",
        "aws.secret.access.key",
        "my_aws_secret_access_key",
        "not_aws_secret_access_key",
        "SecretAccessKey",
        "secretAccessKey",
        "secret_access_key",
        "xaws_secret_access_key",
    ],
    ids=[
        "snake_case",
        "camel_case",
        "pascal_case",
        "hyphen separated",
        "dot separated",
        "prefixed segment",
        "negative prefixed segment",
        "sts pascal_case",
        "sts camel_case",
        "sts snake_case",
        "prefixed trailing secret_access_key segment",
    ],
)
def test_aws_secret_access_key_spellings_are_masked(field_name: str) -> None:
    """AWS API/STS/boto and SDK spellings of the secret access key are masked:
    ``SecretAccessKey``, ``secretAccessKey``, ``secret_access_key``,
    ``aws_secret_access_key``, camelCase, PascalCase, hyphen and dot separated,
    and any key ending in either registered name as a whole segment
    (``my_aws_secret_access_key``, ``not_aws_secret_access_key``,
    ``xaws_secret_access_key``).

    These are the shapes AWS STS responses, boto credential dicts, SDK config
    reprs, JSON bodies, and YAML-ish messages produce, and upstream's
    ``=``-delimited rules do not cover them.
    """
    raw = f"{field_name}: {_QUERY_OPAQUE}"

    out = safe_exception_message(RuntimeError(raw))

    assert out == f"{field_name}: ***"


@pytest.mark.parametrize(
    "field_name",
    [
        "aws_secret_access_key_id",
        "aws_secret_access_keyed",
        "aws_secret_access_key_file",
        "awsSecretAccessKeyExpiry",
        "awssecretaccesskey",
    ],
    ids=[
        "key id suffix",
        "longer word",
        "file path suffix",
        "expiry suffix",
        "no separators",
    ],
)
def test_settings_that_only_resemble_the_aws_secret_are_not_masked(field_name: str) -> None:
    """Trailing-segment matching keeps the widened rule honest: the access key
    ID, file/expiry suffixes, and names without a segment boundary ride.
    Masking them would destroy the diagnostic value of a real setting name
    without protecting a secret."""
    raw = f"{field_name}: {_QUERY_OPAQUE}"

    out = safe_exception_message(RuntimeError(raw))

    assert out == raw


def test_large_failure_text_is_scrubbed_without_collapsing_or_raising() -> None:
    """Failure-path redaction has no input-size ceiling.

    Stacktraces and rendered request diagnostics can be much larger than the
    final display bound. A size-capped redactor would either raise while
    handling the original failure or replace the whole diagnostic with one
    mask; both outcomes lose the failure record rather than just its secret.
    """
    from taskq.obs._redact_exc import mask_credentials

    raw = f"begin:{'x' * 100_000}:aws_secret_access_key={_QUERY_OPAQUE}"

    assert mask_credentials(raw) == f"begin:{'x' * 100_000}:aws_secret_access_key=***"


def test_chained_pydantic_validation_error_redacts_input_and_preserves_field_diagnostics() -> None:
    """A raw pydantic ``ValidationError`` chained at any depth (explicit cause,
    implicit context, exception group, or workflow telemetry via
    ``record_step_laddered``) must never render ``input_value`` or the rejected
    value, while keeping safe field-level diagnostics (loc, type, msg)."""
    from pydantic import BaseModel, ValidationError

    from taskq.obs import render_exception, safe_traceback_text
    from taskq.ratelimit.refs import KeyedRateLimitRef
    from taskq.workflows._obs import record_step_laddered
    from taskq.workflows.api._graph import WorkflowBuildError, _keyed_key_fn_arg

    canary = "canary-chained-pii-918273"

    class _TenantPayload(BaseModel):
        tenant_id: int

    class _RecordingStepSpan:
        def __init__(self) -> None:
            self.events: list[tuple[str, dict[str, object]]] = []
            self.status: tuple[object, str | None] | None = None

        def is_recording(self) -> bool:
            return True

        def set_status(self, status: object, description: str | None = None) -> None:
            self.status = (status, description)

        def add_event(self, name: str, attributes: dict[str, object]) -> None:
            self.events.append((name, attributes))

    ref = KeyedRateLimitRef(
        base_name="tenant-api",
        key_fn=lambda p: str(p.tenant_id),  # type: ignore[attr-defined]  # Why: KeyedRateLimitRef key_fn takes BaseModel statically and _TenantPayload at runtime
        payload_type=_TenantPayload,
        capacity=10.0,
        refill_per_second=1.0,
    )

    with pytest.raises(WorkflowBuildError) as build_exc_info:
        _keyed_key_fn_arg(ref, [{"tenant_id": canary}], what="child_step")

    wf_exc = build_exc_info.value
    assert isinstance(wf_exc.__cause__, ValidationError)

    # Implicit context and ExceptionGroup wrapping shapes
    with pytest.raises(RuntimeError) as ctx_exc_info:
        try:
            _TenantPayload.model_validate({"tenant_id": canary})
        except ValidationError:
            raise RuntimeError("implicit context wrapper")  # noqa: B904  # Why: intentionally exercises implicit __context__ chaining
    implicit_ctx_exc = ctx_exc_info.value

    group_exc = ExceptionGroup("step failures", [wf_exc])

    for exc in (wf_exc, implicit_ctx_exc, group_exc):
        rendered = render_exception(exc)
        parts = safe_exception_parts(exc)
        tb_text = safe_traceback_text(exc)
        assert parts is not None

        for text in (
            rendered.raw_stacktrace,
            rendered.stacktrace,
            rendered.message,
            parts["exception.stacktrace"],
            tb_text,
        ):
            assert canary not in text
            assert "input_value" not in text
            assert "errors.pydantic.dev" not in text

        for text in (rendered.raw_stacktrace, rendered.stacktrace, parts["exception.stacktrace"]):
            assert "tenant_id" in text
            assert "int_parsing" in text

    span = _RecordingStepSpan()
    record_step_laddered(span, wf_exc, retried=False)  # type: ignore[arg-type]  # Why: minimal recording span stand-in for telemetry boundary test
    exc_events = [attrs for name, attrs in span.events if name == "exception"]
    assert len(exc_events) == 1
    span_stacktrace = str(exc_events[0]["exception.stacktrace"])
    assert canary not in span_stacktrace
    assert "input_value" not in span_stacktrace
    assert "tenant_id" in span_stacktrace
    assert "int_parsing" in span_stacktrace


def test_ordinary_exception_chain_with_note_and_group_is_byte_identical_to_stdlib() -> None:
    """The ordinary-exception fast path (no validation error reachable) must
    stay byte-identical to ``traceback.format_exception`` across chained causes,
    ``add_note(...)``, and ``ExceptionGroup`` members."""
    import traceback

    from taskq.obs import safe_traceback_text

    try:
        try:
            inner = ValueError("leaf detail")
            inner.add_note("leaf diagnostic note")
            raise inner
        except ValueError as leaf:
            member = RuntimeError("group member failure")
            member.add_note("member note")
            group = ExceptionGroup("outer group", [member])
            group.add_note("group note")
            raise group from leaf
    except ExceptionGroup as exc:
        expected = "".join(traceback.format_exception(exc))
        assert safe_traceback_text(exc) == expected


def test_sanitized_validation_chain_preserves_notes_repeated_members_and_group_bounds() -> None:
    """When a validation error is reachable, sanitization must preserve
    ``__notes__``, render a group member that is also ``__context__`` without
    empty sub-exception blocks, and enforce CPython's ``max_group_width`` (15)
    and ``max_group_depth`` (10) elision bounds."""
    from pydantic import BaseModel, ValidationError

    from taskq._validation import validate_actor_payload
    from taskq.exceptions import PayloadValidationError
    from taskq.obs import safe_traceback_text

    canary = "canary-secret-redaction-77123"

    class _StrictModel(BaseModel):
        count: int

    def _make_validation_error(marker: str) -> ValidationError:
        try:
            _StrictModel.model_validate({"count": marker})
        except ValidationError as err:
            return err
        raise AssertionError("expected ValidationError")

    # 1. Chained validation error and PayloadValidationError both preserve add_note().
    ve_noted = _make_validation_error(canary)
    ve_noted.add_note("validation-cause-note")
    try:
        try:
            raise ve_noted
        except ValidationError as cause:
            outer = RuntimeError("wrapper failure")
            outer.add_note("outer-wrapper-note")
            raise outer from cause
    except RuntimeError as chained:
        rendered_chained = safe_traceback_text(chained)
        assert "validation-cause-note" in rendered_chained
        assert "outer-wrapper-note" in rendered_chained
        assert "count" in rendered_chained
        assert "int_parsing" in rendered_chained
        assert canary not in rendered_chained
        assert "input_value" not in rendered_chained

    try:
        validate_actor_payload(_StrictModel, {"count": canary}, actor="noted_actor")
    except PayloadValidationError as pve:
        pve.add_note("payload-wrapper-note")
        rendered_pve = safe_traceback_text(pve)
        assert "payload-wrapper-note" in rendered_pve
        assert "count" in rendered_pve
        assert canary not in rendered_pve
        assert "input_value" not in rendered_pve

    # 2. A group member that is also the group's __context__ renders in both
    #    places without emitting an empty sub-exception block.
    shared_ve = _make_validation_error(canary)
    try:
        try:
            raise shared_ve
        except ValidationError:
            raise ExceptionGroup("repeated-member-group", [shared_ve])  # noqa: B904  # Why: intentionally creates implicit __context__ equal to a group member.
    except ExceptionGroup as repeated_group:
        rendered_repeated = safe_traceback_text(repeated_group)
        assert canary not in rendered_repeated
        assert "input_value" not in rendered_repeated
        assert "+---------------- 1 ----------------" in rendered_repeated
        # Both the __context__ block and the group's sub-exception block carry
        # the sanitized validation summary.
        assert rendered_repeated.count("ValidationError: _StrictModel") == 2

    # 3. A 20-child ExceptionGroup respects CPython's max_group_width (15).
    wide_children = [_make_validation_error(f"{canary}-{i}") for i in range(20)]
    wide_group = ExceptionGroup("wide-validation-group", wide_children)
    rendered_wide = safe_traceback_text(wide_group)
    assert canary not in rendered_wide
    assert "input_value" not in rendered_wide
    assert "+---------------- 15 ----------------" in rendered_wide
    assert "+---------------- 16 ----------------" not in rendered_wide
    assert "and 5 more exceptions" in rendered_wide

    # 4. A deeply nested (>10) ExceptionGroup respects CPython's max_group_depth (10)
    #    instead of degrading to the fallback marker.
    nested: BaseException = _make_validation_error(canary)
    for depth in range(15):
        nested = ExceptionGroup(f"depth-{depth}", [nested])
    rendered_deep = safe_traceback_text(nested)
    assert canary not in rendered_deep
    assert "input_value" not in rendered_deep
    assert "<exception traceback rendering failed>" not in rendered_deep
    assert "max_group_depth is 10" in rendered_deep


def test_dotenvmodel_errors_render_input_free_across_message_and_traceback() -> None:
    """dotenvmodel coercion and validation errors echo raw env values on both
    their ``Value:`` and ``Error:`` lines; safe rendering strips the value
    everywhere while keeping the error class and env-var/field identity."""
    from dotenvmodel import (
        ConstraintViolationError,
        MissingFieldError,
        MultipleValidationErrors,
        TypeCoercionError,
        UnknownFieldError,
    )

    from taskq.obs import render_exception, safe_exception_message, safe_str, safe_traceback_text
    from taskq.settings import TaskQSettings

    canary = "synthetic-secret-canary-987654"
    # Real coercion error from TaskQSettings: raw str(exc) quotes the canary on
    # both the ``Value:`` line and the ``Error:`` line.
    with pytest.raises(TypeCoercionError) as coercion_refused:
        TaskQSettings.load_from_dict({"TASKQ_ADMIN_PORT": canary})
    coercion_exc = coercion_refused.value
    raw = str(coercion_exc)
    assert raw.count(canary) >= 2, f"precondition: canary must appear in Value and Error: {raw!r}"

    for rendered in (
        safe_str(coercion_exc),
        safe_exception_message(coercion_exc),
        safe_traceback_text(coercion_exc),
        render_exception(coercion_exc).message,
        render_exception(coercion_exc).stacktrace,
    ):
        assert canary not in rendered
        assert "Value:" not in rendered
        assert "TypeCoercionError" in rendered
        assert "TASKQ_ADMIN_PORT" in rendered

    # Chained dotenvmodel cause under a wrapper exception is scrubbed too.
    try:
        try:
            raise coercion_exc
        except TypeCoercionError as cause:
            raise RuntimeError("settings load failed after 0.05s") from cause
    except RuntimeError as chained:
        chained_rendered = render_exception(chained)
        assert canary not in chained_rendered.stacktrace
        assert "0.05s" in chained_rendered.message
        assert "TASKQ_ADMIN_PORT" in chained_rendered.stacktrace

    # ConstraintViolationError with default safe_message=False strips raw value
    # even when error_msg quotes it; safe_message=True preserves the safe prose.
    unsafe_constraint = ConstraintViolationError(
        field_name="log_format",
        value=canary,
        constraint="validator",
        error_msg=f"log_format must be one of ['console', 'json'], got {canary!r}",
        env_var_name="TASKQ_LOG_FORMAT",
    )
    unsafe_out = safe_exception_message(unsafe_constraint)
    assert canary not in unsafe_out
    assert "TASKQ_LOG_FORMAT" in unsafe_out
    assert "ConstraintViolationError" in unsafe_out

    safe_constraint = ConstraintViolationError(
        field_name="pg_dsn",
        value=canary,
        constraint="validator",
        error_msg="TASKQ_PG_DSN names the SQLAlchemy driver scheme 'asyncpg'.",
        env_var_name="TASKQ_PG_DSN",
        safe_message=True,
    )
    safe_out = safe_exception_message(safe_constraint)
    assert canary not in safe_out
    assert "TASKQ_PG_DSN" in safe_out
    assert "asyncpg" in safe_out

    # Aggregate MultipleValidationErrors scrubs every member.
    missing = MissingFieldError("pg_dsn", env_var_name="TASKQ_PG_DSN")
    unknown = UnknownFieldError("TASKQ_TYPO_VAR")
    aggregate = MultipleValidationErrors([coercion_exc, unsafe_constraint, missing, unknown])
    agg_out = safe_exception_message(aggregate)
    assert canary not in agg_out
    assert "TASKQ_ADMIN_PORT" in agg_out
    assert "TASKQ_LOG_FORMAT" in agg_out
    assert "TASKQ_PG_DSN" in agg_out
    assert "TASKQ_TYPO_VAR" in agg_out


def test_postgres_dsn_refusals_render_input_free_for_raw_strings_and_typed_overrides() -> None:
    """A refused Postgres DSN never reaches a log or traceback with its endpoint.

    dotenvmodel masks the ``Value:`` line of both failures, but each keeps the
    input somewhere an operator surface could print: a raw ``+driver`` string
    keeps the rejected scheme on its ``Error:`` line, and a parent-typed
    override keeps the caller's own URL on ``str(error.value)``. Safe rendering
    drops the value and the endpoint on both paths while keeping the error
    class and the environment variable the operator can correct.
    """
    from dotenvmodel import TypeCoercionError
    from dotenvmodel.types import PostgresDsn

    from taskq.obs import render_exception, safe_str, safe_traceback_text
    from taskq.settings import TaskQSettings

    secret = "dsn-redaction-secret-canary-2468"
    host = "dsn-redaction-host.example.internal"

    with pytest.raises(TypeCoercionError) as raw_refused:
        TaskQSettings.load_from_dict({"TASKQ_PG_DSN": f"postgresql+asyncpg://u:{secret}@{host}/db"})
    raw_error = raw_refused.value
    # Precondition: the raw diagnostic names the scheme and masks only the value.
    assert "postgresql+asyncpg" in str(raw_error)
    assert secret not in str(raw_error)

    caller_dsn = PostgresDsn(f"postgresql://u:{secret}@{host}/db")
    with pytest.raises(TypeCoercionError) as override_refused:
        TaskQSettings.load(
            read_dotfiles=False, read_environ=False, overrides={"pg_dsn": caller_dsn}
        )
    override_error = override_refused.value
    # Precondition: this path echoes the caller's own instance, host included.
    assert secret in str(override_error.value)
    assert host in str(override_error)

    for error in (raw_error, override_error):
        for rendered in (
            safe_str(error),
            safe_exception_message(error),
            safe_traceback_text(error),
            render_exception(error).message,
            render_exception(error).stacktrace,
        ):
            assert secret not in rendered
            assert host not in rendered
            assert "Value:" not in rendered
            assert "TypeCoercionError" in rendered
            assert "TASKQ_PG_DSN" in rendered


def test_pydantic_and_dotenvmodel_validation_errors_both_strip_rejected_input() -> None:
    """Both Pydantic ``ValidationError`` and dotenvmodel ``TypeCoercionError``
    strip rejected input while preserving structural diagnostics, and non-secret
    timeout diagnostics pass through unchanged."""
    from dotenvmodel import TypeCoercionError
    from pydantic import BaseModel

    from taskq.obs import safe_exception_message

    canary = "rejected-secret-value-42"

    class _SamplePayload(BaseModel):
        retries: int

    with pytest.raises(Exception) as pydantic_refused:
        _SamplePayload.model_validate({"retries": canary})
    pydantic_out = safe_exception_message(pydantic_refused.value)
    assert canary not in pydantic_out
    assert "input_value" not in pydantic_out
    assert "_SamplePayload" in pydantic_out
    assert "retries" in pydantic_out

    dotenv_exc = TypeCoercionError(
        field_name="pool_min_size",
        value=canary,
        error_msg=f"invalid literal for int() with base 10: {canary!r}",
        field_type=int,
        env_var_name="TASKQ_POOL_MIN_SIZE",
    )
    dotenv_out = safe_exception_message(dotenv_exc)
    assert canary not in dotenv_out
    assert "TASKQ_POOL_MIN_SIZE" in dotenv_out
    assert "TypeCoercionError" in dotenv_out

    timeout_out = safe_exception_message(
        TimeoutError("health capability probe timed out after 0.05s")
    )
    assert "0.05s" in timeout_out


def test_structlog_processor_scrubs_detail_field_while_keeping_lock_diagnostics() -> None:
    """The central structlog exception-field scrubber redacts credentials and
    DETAIL row-value lines in string ``detail`` fields while preserving standard
    PostgreSQL deadlock lock diagnostics and non-string ``detail`` values."""
    from taskq.obs._structlog import (  # pyright: ignore[reportPrivateUsage]  # Why: testing the central structlog redaction processor seam directly.
        _scrub_exception_fields,
    )

    secret_canary = "detail-secret-password-9911"
    row_canary = "tenant-subject-canary-7733"
    sensitive_event = _scrub_exception_fields(
        None,
        "warning",
        {
            "event": "timescale-ddl-deadlock-retry",
            "operation": "swap_table_metadata",
            "detail": (
                f"postgresql://taskq:{secret_canary}@db.example.internal:5432/taskq\n"
                f"DETAIL:  Key (identity_key)=({row_canary}) already exists."
            ),
        },
    )
    scrubbed_detail = str(sensitive_event["detail"])
    assert secret_canary not in scrubbed_detail
    assert row_canary not in scrubbed_detail
    assert "postgresql://taskq:***@db.example.internal:5432/taskq" in scrubbed_detail

    pg_lock_diagnostic = (
        "Process 1234 waits for AccessExclusiveLock on relation 5678 of database 9012; "
        "blocked by process 4321."
    )
    diagnostic_event = _scrub_exception_fields(
        None,
        "warning",
        {
            "event": "timescale-ddl-deadlock-retry",
            "detail": pg_lock_diagnostic,
        },
    )
    assert diagnostic_event["detail"] == pg_lock_diagnostic

    structured_detail = {"step": "ok", "count": 2}
    non_string_event = _scrub_exception_fields(
        None,
        "info",
        {
            "event": "structured-detail-passthrough",
            "detail": structured_detail,
        },
    )
    assert non_string_event["detail"] is structured_detail
