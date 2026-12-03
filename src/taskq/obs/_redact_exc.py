"""Credential- and PII-safe exception text for telemetry spans and logs.

Spans and JSON log lines leave the trust boundary for whatever telemetry
backend is configured (Azure Monitor / Application Insights, an OTLP
collector, a vendor SaaS), so exception text must be scrubbed before it goes
there -- the same discipline :func:`taskq._dsn.dsn_host` already applies to
logs, which the span path bypassed entirely.

Three concrete leaks, all verified by execution rather than assumed:

* **Postgres error DETAIL carries row values.** ``str()`` of an asyncpg
  ``PostgresError`` appends the server's ``DETAIL:`` and ``HINT:`` lines, and
  for a constraint violation the DETAIL quotes the offending column values --
  ``Key (idempotency_key)=(customer-4417-...) already exists.`` TaskQ's
  ``idempotency_key``, ``identity_key`` and ``fairness_key`` are all
  caller-supplied and routinely carry tenant or subject identifiers.
* **Credentials in URI-shaped text.** Any ``scheme://user:password@host``
  (the empty-username ``scheme://:password@host`` form included) and any
  password-family connection parameter -- query string (``?password=…``) or
  libpq keyword/value (``host=db … password=…``, single-quoted values
  included), in any casing -- appearing in a message is masked, so a DSN
  that reaches an exception by any route cannot be forwarded verbatim, in
  whichever spelling it carries the credential.
* **Bearer tokens and signatures in HTTP-failure bodies.** A managed-identity
  credential failure (azure-identity's ``HttpResponseError`` shape) appends
  the HTTP body to ``str(exc)``, and the body carries a raw access token --
  as a standalone JWT, after ``Authorization: Bearer``, as a bare scheme
  word with no header name around it (``Bearer <opaque>``, the raw header
  VALUE a dependency returns; ``Basic <base64 user:password>`` and the
  GitHub ``Token`` scheme included), or under its own OAuth token name
  (``access_token``/``refresh_token``/``id_token``, camelCase included),
  which is what catches an OPAQUE token the JWT shape cannot see. Presigned
  AWS query strings carry the same class of credential as
  ``X-Amz-Signature=``/``Signature=``/``sig=`` values. OAuth names, JWTs and
  presigned-URL signatures are ``tors.scrub_log_text`` rules; the framed and
  bare scheme words are the two bounded regexes below (see
  :func:`_scrub_text` for the split and why).

  Stated limits, so the next reader knows they are decisions rather than
  gaps: a token whose header name was corrupted by homoglyphs is not caught
  (the masks are literal, and a corrupted name is not the header the
  credential was sent under); an opaque credential appearing with NEITHER a
  scheme word nor a token name around it is not caught (masking arbitrary
  long strings would over-redact diagnostics); a bare scheme word whose
  value carries no digit rides (the digit requirement is what keeps the
  common nouns "token"/"basic" out of honest prose -- every realistic
  credential alphabet carries digits). The JWT rule is ``eyJ``-strict (the
  JOSE-header prefix), so it leaves dotted hostnames alone -- narrower than
  the conservative three-segment Python shape it replaces, which masked a
  hostname whose three labels were each 16+ base64url chars.

Scope, deliberately narrow: only ``DETAIL`` is dropped. ``HINT`` is Postgres's
suggested fix and ``CONTEXT`` is the PL/pgSQL call stack -- both structural,
neither quotes a row value, and neither needs deletion for privacy's
sake. Dropping them leaves an operator with a constraint name and nothing else.

The DETAIL drop is switchable off by :func:`set_exception_redaction_enabled`
(``TASKQ_EXCEPTION_REDACTION_ENABLED=false``) for advanced debugging, and the
worker warns loudly at startup when it is. The credential masks are not
switchable: no debugging case justifies shipping a password or token to a
telemetry vendor.

Note ``opentelemetry``'s ``Span.record_exception`` always derives
``exception.message`` from ``str(exception)`` with no hook to override it,
which is why this module emits its own ``exception`` event instead of calling
it.
"""

from __future__ import annotations

import re
import sys
import traceback
from dataclasses import dataclass
from types import TracebackType
from typing import TYPE_CHECKING, Final

from opentelemetry.trace import StatusCode
from tors import SECRET_RULES_DEFAULT, CompiledRedactor, Rule, scrub_log_text, scrub_secrets

from taskq._json import sanitize_nul_str, sanitize_surrogates

if TYPE_CHECKING:
    from opentelemetry.trace import Span
    from tors import LogRuleName, SecretRuleName

__all__ = [
    "EXCEPTION_MESSAGE_FIELDS",
    "EXCEPTION_TRACEBACK_FIELDS",
    "ExceptionText",
    "ScrubbedText",
    "add_exception_event",
    "mask_credentials",
    "record_exception_safe",
    "record_exception_text",
    "render_exception",
    "safe_exception_message",
    "safe_exception_parts",
    "safe_repr",
    "safe_str",
    "scrub_exception_field",
    "set_exception_message_max_chars",
    "set_exception_redaction_enabled",
]

#: Rules handed to ``tors.scrub_secrets``: the high-precision vendor families
#: (AWS, Slack, Stripe, GitHub, PEM blocks, Airtable, SendGrid, webhook
#: secrets, Hugging Face, Groq, npm, PyPI) plus truncated PEM blocks -- a key
#: read only part-way through. ``github_legacy_token`` is deliberately not
#: selected: it matches every bare 40-hex run, so it would rewrite git commit
#: SHAs and SHA-1 digests that appear in exception text.
_TORS_SECRET_RULES: Final[tuple[SecretRuleName, ...]] = (
    *SECRET_RULES_DEFAULT,
    "pem_key_truncated",
)

#: Rules handed to ``tors.scrub_log_text`` for Postgres DETAIL lines and
#: the credential grammars it owns (one GIL-detached Rust pass). Four of
#: ``tors.LOG_RULES_ALL``'s names are deliberately left out, each for its own
#: reason:
#:
#: * ``auth_headers`` -- the two bearer regexes below own the scheme framing.
#:   tors's rule masks prose (``bearer bond custodian``) while missing bare
#:   ``Token``/``Basic`` header values, and the audit subject is honest
#:   attribution.
#: * ``secret_tokens`` -- redundant: ``scrub_secrets`` already ran and wrote
#:   its ``<head>~<12-hex>`` correlation tokens. (Running the rule does NOT
#:   rewrite those tokens; the cost of adding it is that a token
#:   ``scrub_secrets`` missed would become a bare ``***``, losing the
#:   correlation form triage reads.)
#: * ``uri_query_creds`` -- subsumed by ``uri_query_creds_extended``.
#: * ``pem_key_truncated`` -- already selected by ``_TORS_SECRET_RULES`` for
#:   ``scrub_secrets``.
#:
#: The tuple stays explicit rather than derived from ``LOG_RULES_ALL`` so a
#: rule a future ``tors`` adds cannot silently widen over-redaction of
#: exception diagnostics; ``test_log_rules_cover_the_tors_log_catalogue``
#: pins the exact set difference, forcing a deliberate review.
_TORS_LOG_RULES_WITH_DETAIL: Final[tuple[LogRuleName, ...]] = (
    "pg_detail_lines",
    "uri_userinfo",
    "oauth_tokens",
    "jwt_tokens",
    "presigned_url_sigs",
    "uri_query_creds_extended",
    "libpq_conninfo_creds",
)
#: The same pass with the DETAIL drop switched off -- the only rule the
#: redaction toggle governs. Derived, so a credential rule added above cannot
#: drift out of the toggle-off pass (which would make it switchable off).
_TORS_LOG_RULES_CREDS_ONLY: Final[tuple[LogRuleName, ...]] = tuple(
    rule for rule in _TORS_LOG_RULES_WITH_DETAIL if rule != "pg_detail_lines"
)

_OAUTH_FIELD_NAMES: Final[tuple[str, ...]] = (
    "access_token",
    "refresh_token",
    "id_token",
    "accessToken",
    "refreshToken",
    "idToken",
)
#: Credential names the extended query rule does not cover. They share the
#: OAuth lanes' quote-preserving masks, but their presence must arm that pass
#: even when the value contains no backslash.
_EXTRA_SECRET_FIELD_NAMES: Final[tuple[str, ...]] = (
    "client_secret",
    "aws_secret_access_key",
)
_KEYED_CREDENTIAL_FIELD_NAMES: Final[tuple[str, ...]] = (
    *_OAUTH_FIELD_NAMES,
    *_EXTRA_SECRET_FIELD_NAMES,
)

#: OAuth values can contain JSON backslash escapes. The general log grammar
#: treats a backslash as a value delimiter, so an escaped value is masked only
#: up to its first escape (leaving a decodable suffix) or skipped entirely (an
#: all-escaped value), and this compiled backstop consumes the whole value.
#: One lane per quote mode, because each quoted replacement restores that
#: lane's quote framing to keep masked JSON valid, while the unquoted lane --
#: a message interpolated as ``f"access_token={value}"``, with no ``?``/``&``
#: anchor for ``uri_query_creds_extended`` and no quote for the other three --
#: gets the bare mask. The quote modes are disjoint, so the lanes are
#: independent of their order.
_OAUTH_ESCAPED_VALUE_REDACTOR: Final[CompiledRedactor] = CompiledRedactor(
    [
        Rule.kv(
            "oauth_double",
            _KEYED_CREDENTIAL_FIELD_NAMES,
            anchors=(),
            allow_spaces=True,
            quote_modes=("double",),
            replace='"***"',
        ),
        Rule.kv(
            "oauth_single",
            _KEYED_CREDENTIAL_FIELD_NAMES,
            anchors=(),
            allow_spaces=True,
            quote_modes=("single",),
            replace="'***'",
        ),
        Rule.kv(
            "oauth_json_escaped",
            _KEYED_CREDENTIAL_FIELD_NAMES,
            anchors=(),
            allow_spaces=True,
            quote_modes=("json_escaped",),
            replace=r"\"***\"",
        ),
        Rule.kv(
            "oauth_unquoted",
            _KEYED_CREDENTIAL_FIELD_NAMES,
            anchors=(),
            allow_spaces=True,
            quote_modes=("unquoted",),
            replace="***",
        ),
    ]
)

#: ``Authorization: <scheme> <token>`` in any casing and loose around the colon
#: and spaces, for the scheme words a credential header carries: ``bearer``,
#: and -- the later revision -- ``token`` (the GitHub scheme still in the wild)
#: and ``basic`` (whose value is base64 ``user:password``). Group 1 keeps the
#: header text verbatim so the masked form still
#: reads ``Bearer ***``; the token class stops at whitespace and the list
#: delimiters a rendered header or a JSON-ish body can carry. ``[ \t]``, not
#: ``\s``: ``\s`` crosses newlines, and a value that can only be terminated by
#: a line boundary must not be able to peer past one.
#:
#: The optional ``["'\\]`` runs around the colon and the scheme word admit the
#: quoted header spellings a response body or a repr()d dict renders: JSON
#: (``"Authorization": "Bearer ..."``, the ``\"``-escaped form included) and
#: Python repr (``{'Authorization': 'Bearer ...'}``). The classes only match
#: runs of quotes, backslashes and blanks, so they cannot jump over the
#: letters of an intervening value to reach an unrelated scheme word -- the
#: first non-blank, non-quote character after the colon must literally be
#: the scheme word. Without them an opaque token under a quoted header
#: shipped verbatim: the JWT pass cannot see a token with no dot structure,
#: which is exactly what an error body echoing request headers carries.
#: The token class also stops at ``'`` and ``\`` for the same reason: the
#: closing quote of a quoted value must terminate the token, not ride with
#: it.
#:
#: Matched before the JWT rule (which runs in the Rust pass below): the
#: header form is the more specific shape, so it claims the value first and
#: the JWT rule finds nothing left of it to re-match.
_BEARER_TOKEN_RE = re.compile(
    r"(\bauthorization[\"'\\]*[ \t]*:[ \t]*[\"'\\]*[ \t]*"
    r"(?:bearer|token|basic)[ \t]+)[^\s,;\"'\\]+",
    re.IGNORECASE,
)

#: A Bearer-scheme token without the ``Authorization:`` header name around
#: it -- the raw header value (``request.headers["authorization"]`` renders
#: ``Bearer <token>``, the header name is the dict key, not the value), which
#: is the most natural "return the credential" mistake a dependency can make
#: and which the header-keyed mask above cannot see. The same gap swallowed
#: the other scheme words a rendered header carries (``Token``, the GitHub
#: scheme; ``Basic``, whose value is base64 user:password) and the quoted
#: JSON renderings of a Token-scheme header.
#:
#: So this pass claims the scheme word bare: ``bearer|token|basic`` followed
#: by whitespace and a value. Two guards keep prose intact -- the common
#: nouns "token"/"basic" appear in honest text ("token revocation service",
#: "basic authentication reviewer"), unlike the header-keyed pass, whose
#: frame is unambiguous:
#:
#: * a length floor of 16 on the value (``bearer bond``, ``token bucket``
#:   ride);
#: * the value must carry a digit. Every realistic credential alphabet --
#:   hex, base64, base64url, JWT -- carries digits; English prose does not.
#:   This is what lets the common-noun scheme words into the pattern at all
#:   ("token rate-limiting-algorithm" survives, a lowercase-letter value
#:   rides -- a stated limit, the same fail-open-for-prose trade the
#:   too-generic-name exclusions make).
#:
#: Runs after the header-keyed pass (which claims the framed value first;
#: its ``***`` output is 3 chars and cannot re-match here) and before the
#: OAuth-token and JWT rules in the Rust pass below, so a bare scheme word
#: claims its value before the shape-generic rules see it. Group 1 keeps the
#: scheme verbatim so the masked form still reads ``Bearer ***`` -- the
#: non-secret frame survives, which is what the audit subject's
#: redact-and-log binding leans on.
_BEARER_SCHEME_RE = re.compile(
    r"(\b(?:bearer|basic|token)[ \t]+)[^\s,;\"'\\]{16,}",
    re.IGNORECASE,
)


def _bare_scheme_repl(match: re.Match[str]) -> str:
    """The replacement for :data:`_BEARER_SCHEME_RE`: mask the value only
    when it carries a digit (see the pattern's guards). A function repl,
    not a regex arm, so the digit check costs one pass over the matched
    value instead of a backtracking lookahead on every start position."""
    scheme = match.group(1)
    value = match.group(0)[len(scheme) :]
    if any(ch.isdigit() for ch in value):
        return f"{scheme}***"
    return match.group(0)


#: Default bound on scrubbed message text. 2000 to match
#: ``web/admin/jobs.py``'s ``_TRACEBACK_DISPLAY_LIMIT``, one number for "how
#: much error text do we keep", not two. Overridable via
#: ``TASKQ_EXCEPTION_MESSAGE_MAX_CHARS`` because no single number suits both a
#: terse constraint violation and an actor that formats a large object into its
#: message. Truncation reports the remainder rather than ending mid-sentence, so
#: an operator can see text was dropped and raise the bound.
_DEFAULT_MAX_MESSAGE_CHARS = 2000

_max_message_chars: int = _DEFAULT_MAX_MESSAGE_CHARS

#: Whether detail lines are dropped. Default True: the safe behaviour is what
#: an operator gets by doing nothing. Set False by worker startup from
#: ``TASKQ_EXCEPTION_REDACTION_ENABLED``.
_redaction_enabled: bool = True


def set_exception_redaction_enabled(enabled: bool) -> None:
    """Set the module-level exception-redaction flag.

    Mirrors :func:`taskq.obs.set_otel_enabled`: worker startup calls this once
    after loading ``WorkerSettings`` so every scrub site reads a module global
    instead of importing ``settings`` (which would be a circular import from
    the modules that depend on ``obs``).

    Passing ``False`` disables the DETAIL drop on both the span and the log
    channel -- they share :func:`_scrub_text`, so the toggle cannot be applied
    to one and not the other. It does not disable any credential mask.
    """
    global _redaction_enabled
    _redaction_enabled = enabled


def _scrub_text(text: str) -> str:
    """Drop Postgres DETAIL lines and mask every credential family in *text*.

    Each stage is the identity on text it has nothing to do with, so clean
    text comes back as the caller's own object:

    1. Lone surrogates are escaped -- Rust's string borrow rejects them.
       ASCII needs no check; other valid Unicode is probed with a strict
       UTF-8 encode, so only text that really carries a surrogate pays for
       an escaped replacement string.
    2. ``tors.scrub_secrets`` rewrites vendor secret-key material (AWS,
       Slack, Stripe, GitHub, PEM blocks and the other major-service
       grammars, truncated PEM keys included) into ``<head>~<12-hex>``
       correlation tokens.
    3. ``tors.scrub_log_text`` drops Postgres DETAIL lines -- the
       ``_redaction_enabled`` toggle's only effect -- and masks URI/libpq
       credentials, OAuth token fields, ``eyJ``-led JWTs and presigned-URL
       signatures.

    The two bearer regexes sit between passes 2 and 3: tors's ``auth_headers``
    rule masks prose (``bearer bond custodian``) while missing bare ``Token``/
    ``Basic`` header values, so the scheme framing stays here where the digit
    guard keeps honest attribution intact. A compiled ``kv`` backstop then
    consumes OAuth values containing backslash escapes -- quoted and unquoted
    alike, preserving each lane's quote framing. It runs when a backslash
    remains after the log pass, or when one of the additional credential names
    that ``uri_query_creds_extended`` does not cover is present.

    Both Rust passes run on every call -- they are linear scans that return
    their argument unchanged when nothing matches (~1 us on a clean line). A
    Python trigger list used to gate the secret pass; it was deleted on
    purpose, because a hand-maintained list of vendor prefixes silently blinds
    the scrub to every family ``tors`` adds.
    """
    original = text
    # Why base "str" dispatch on every gate below: a CPython ``__str__`` may
    # return a ``str`` SUBCLASS, and an actor's exception class is the actor
    # author's code, so an overridden ``isascii``/``encode``/``lower`` could
    # skip the surrogate escape (raising out of the failure path) or the
    # bearer masks (shipping the credential). The gates decide what the text
    # IS, so they read it as a plain ``str``.
    if not str.isascii(text):
        try:
            str.encode(text, "utf-8")
        except UnicodeEncodeError:
            text = sanitize_surrogates(text)
    text = scrub_secrets(text, rules=_TORS_SECRET_RULES)
    lowered = str.lower(text)
    if "bearer" in lowered or "token" in lowered or "basic" in lowered:
        text = _BEARER_TOKEN_RE.sub(r"\1***", text)
        text = _BEARER_SCHEME_RE.sub(_bare_scheme_repl, text)
    scrubbed = scrub_log_text(
        text,
        rules=_TORS_LOG_RULES_WITH_DETAIL if _redaction_enabled else _TORS_LOG_RULES_CREDS_ONLY,
    )
    if str.__contains__(scrubbed, "\\") or any(
        name in lowered for name in _EXTRA_SECRET_FIELD_NAMES
    ):
        scrubbed = _OAUTH_ESCAPED_VALUE_REDACTOR.scrub(scrubbed)
    # Why: re.sub allocates an equal string when _bare_scheme_repl leaves an
    # embedded digitless prose match unchanged. Restore the caller's object on
    # that no-op path; the common no-match path already arrives here identical.
    # Base str equality is deliberate: a subclass's overridden __eq__ must not
    # be able to vote changed (and possibly still secret-bearing) text back in.
    return original if scrubbed is original or str.__eq__(scrubbed, original) is True else scrubbed


def mask_credentials(text: str) -> str:
    """Apply :func:`_scrub_text` to a plain string crossing a trust boundary.

    Runs surrogate sanitization, vendor-secret scrubbing (``tors.scrub_secrets``),
    the bearer/scheme masks, and ``tors.scrub_log_text`` (URI userinfo, extended
    URI query credentials, libpq conninfo passwords, OAuth token fields, JWTs,
    presigned-URL signatures).
    Note: lone UTF-16 surrogates are backslash-escaped before crossing into
    Rust, so callers checking ``masked != raw`` must treat that as "modified by
    sanitization or credential masking".
    """
    return _scrub_text(text)


def set_exception_message_max_chars(limit: int) -> None:
    """Set the module-level bound on scrubbed message text.

    Mirrors :func:`set_exception_redaction_enabled`: a module global set once
    at worker startup, so the obs layer needs no import of settings.
    """
    global _max_message_chars
    _max_message_chars = limit


def _bound_message(text: str) -> str:
    """Strip and length-bound scrubbed message text.

    Reports the dropped character count, matching ``_truncate_traceback`` in
    the admin UI, a bare "...[truncated]" hides how much is missing, so an
    operator cannot tell whether raising the bound would help.
    """
    text = str.strip(text)
    if len(text) <= _max_message_chars:
        return text
    remaining = len(text) - _max_message_chars
    return text[:_max_message_chars] + f"... ({remaining} more characters)"


class ScrubbedText(str):
    """Exception text that has been through :func:`_scrub_text`.

    A ``str`` in every other respect, so every renderer and serializer treats
    it as plain text. The type is the invariant: the log processor
    (``_scrub_exception_fields``) passes a ``ScrubbedText`` field through
    untouched, which is what lets a handler scrub a traceback once and emit it
    on several log lines. Only this module constructs one from freshly
    rendered text; a caller that needs one holds a value that already is one.
    """

    __slots__ = ()

    def nul_escaped(self) -> ScrubbedText:
        """The same text with NUL codepoints rewritten to the visible ``\\x00``.

        Scrubbing must run before the escape, never after: the credential
        mask's keyword boundary is a lookbehind for a non-word character, and
        the escape's trailing ``0`` satisfies it in the wrong direction, so
        ``\\x00password=…`` escaped first ships the password. The escape
        itself introduces only backslash, ``x`` and ``0`` -- it cannot
        reassemble a DETAIL line or a credential the scrub removed, so the
        result keeps its scrubbed standing.
        """
        return ScrubbedText(sanitize_nul_str(self))

    def log_escaped(self) -> ScrubbedText:
        """The same text made renderable by every log sink: NUL rewritten to
        the visible ``\\x00`` and lone surrogates to their backslash form.

        A log line's text is derived from an uncontrolled exception and
        crosses every renderer the active structlog chain can install. A
        JSON chain renders through a strict UTF-8 encoder (orjson), and a
        lone surrogate -- a legal ``str`` no UTF-8 encoder accepts -- makes
        that render raise inside the failure handler, killing the
        classification and the terminal write behind it; the job is left
        running. ``str.encode("utf-8", "backslashreplace")`` is the
        identity for any string a UTF-8 encoder already accepts, so clean
        text passes byte-for-byte. Like ``nul_escaped``, this runs on
        already-scrubbed text: the escape introduces only backslash, ``x``
        and hex digits, which cannot reassemble a credential the scrub
        removed.
        """
        return ScrubbedText(sanitize_surrogates(sanitize_nul_str(self)))


@dataclass(frozen=True, slots=True)
class ExceptionText:
    """One rendering of an exception, shared by every sink that reports it.

    A failed attempt is reported on the ``attempt.N`` span, on the
    ``job_exception`` and ``job-failed`` log lines and in the durable
    ``ErrorInfo``. Rendering the traceback and scrubbing it are the dominant
    CPU cost of a failed job (a 27-frame traceback is ~0.8 ms to render in
    Python, plus ~10 us GIL-free in Rust to scrub), so :func:`render_exception`
    does each once and the sinks are handed this value rather than the
    exception.

    ``raw_stacktrace`` is unscrubbed: the durable row lives inside the trust
    boundary and keeps the DETAIL row values the operator needs; only the
    telemetry-bound text is scrubbed.
    """

    type_name: str
    """``__qualname__`` of the exception class, as OTel's ``exception.type``."""

    raw_stacktrace: str
    """``traceback.format_exception`` output, verbatim."""

    message: ScrubbedText
    """``str(exc)`` scrubbed and length-bounded -- see :func:`safe_exception_message`."""

    stacktrace: ScrubbedText
    """``raw_stacktrace`` scrubbed line-wise, never length-bounded, so it stays diagnostic."""


def render_exception(exc: BaseException) -> ExceptionText:
    """Render and scrub *exc* once, for every sink that reports it.

    A traceback's final line is the exception repr, so the same DETAIL text
    reappears there if it is not stripped. Chained causes are included, so each
    of their messages needs the same treatment -- hence scrubbing the rendered
    string rather than only the head exception.

    Caveat: a traceback also quotes the SOURCE LINE of each
    frame. Those come from TaskQ's own source, not from data, so they carry no
    row values -- but a secret written as a literal in application code would
    appear. Do not put credentials in source.
    """
    raw_stacktrace = safe_traceback_text(exc)
    return ExceptionText(
        # Why _safe_type_attr, not the raw attribute: the qualname, unlike
        # the name, can carry a lone surrogate (cpython locks type names to
        # UTF-8 but accepts any string in __qualname__), a metaclass can
        # raise on the access itself, and the render is the one conversion
        # every sink of the exception's identity shares.
        type_name=_safe_type_attr(exc, "__qualname__"),
        raw_stacktrace=raw_stacktrace,
        # Why safe_str: the exception is uncontrolled (an actor raises it);
        # a __str__ that raises must degrade to the constant marker, not
        # convert inside the handler that was classifying it.
        message=ScrubbedText(_bound_message(_scrub_text(safe_str(exc)))),
        stacktrace=ScrubbedText(_scrub_text(raw_stacktrace)),
    )


def safe_exception_message(exc: BaseException) -> str:
    """Exception text with Postgres DETAIL dropped and credentials masked.

    The primary Postgres message is kept: it is a static template naming the
    constraint or relation, which is the part that is actually diagnostic.
    ``HINT`` and ``CONTEXT`` are kept for the same reason -- neither carries
    row values, and both are what an operator reads next.

    The ``str()`` is guarded: the exception is uncontrolled input (an actor
    raises it), and an exception whose own ``__str__`` raises would otherwise
    convert here, inside the handler that was classifying it, into an uncaught
    ``TypeError`` that escapes the classification entirely. The fallback
    mirrors CPython's own traceback rendering for the same condition
    ("<exception str() failed>"), so sinks stay consistent.
    """
    return _bound_message(_scrub_text(safe_str(exc)))


def safe_str(exc: BaseException) -> str:
    """``str(exc)`` that cannot raise, for uncontrolled exceptions.

    The one conversion every sink of raw exception text shares: a hostile
    or broken ``__str__`` (an actor's exception class is the attacker's
    code) must degrade to a constant marker instead of raising a fresh
    exception inside a caller's ``except`` block and escaping the
    classification that was running. Unlike :func:`safe_exception_message`
    this is the RAW text (no scrub, no bound) - call sites that derive
    stored/log fields from it apply their own guards
    (``sanitize_nul_str``), and the render-once invariant
    (``render_exception`` is the single scrub) is not paid twice. The
    fallback marker mirrors CPython's own traceback rendering for the same
    condition (measured on 3.14: ``format_exception`` survives and prints
    ``Boom: <exception str() failed>``), so a reader sees one idiom. The
    catch is a BARE ``except BaseException`` for the same reason CPython's
    ``traceback._safe_string`` uses one: a ``__str__`` may raise any
    ``BaseException`` subclass, and ``except Exception`` would let it
    convert inside the guard. Swallowing a ``CancelledError`` here is safe:
    this is a string-rendering helper, never an await point, so there is no
    suspension it could strand.
    """
    try:
        return str(exc)
    # Why BaseException: cpython's traceback._safe_string idiom - a hostile
    # __str__ may raise any BaseException subclass, and this helper is a
    # pure string render, never an await point, so a swallowed
    # CancelledError cannot strand anything.
    except BaseException:
        return "<exception str() failed>"


def safe_repr(exc: BaseException) -> str:
    """``repr(exc)`` that cannot raise, for uncontrolled exceptions.

    The ``except``-handler logs that render ``repr(exc)`` (hook failures,
    classifier failures) would otherwise have their own swallow converted
    into an escape by a ``__repr__`` that raises - the same defect shape as
    :func:`safe_str`, one level deeper. The fallback keeps the class name
    because it is the one diagnostic that survives (pinned), but the NAME
    ACCESS is guarded too: a metaclass can define ``__name__`` as a
    property that raises, so even the interpolation is uncontrolled input
    and degrades to ``<unknown>``.
    """
    try:
        return repr(exc)
    # Why BaseException: same reasoning as :func:`safe_str` directly above -
    # a hostile __repr__ may raise any BaseException subclass, and this
    # helper is a pure string render, never an await point, so a swallowed
    # CancelledError cannot strand anything.
    except BaseException:
        try:
            name = type(exc).__name__
        except BaseException:
            name = "<unknown>"
        return f"<exception repr() failed: {name}>"


#: A validated ``(cls, exc, tb)`` triple ready for ``traceback.format_exception``.
_ResolvedExcInfo = tuple[type[BaseException], BaseException, TracebackType | None]

#: What structlog event dicts can carry on the ``exc_info`` key. Untrusted
#: boundary input: the tuple members are ``object`` until validated at runtime,
#: so the ``_resolve_exc_info`` narrowing checks are essential, not redundant.
_ExcInfoInput = bool | BaseException | tuple[object, object, object] | None


def _resolve_exc_info(value: _ExcInfoInput) -> _ResolvedExcInfo | None:
    """Resolve structlog-style ``exc_info`` into a real ``(cls, exc, tb)`` triple.

    Mirrors the documented semantics of structlog's ``format_exc_info``: a
    ``BaseException`` instance, a valid 3-tuple, or any other truthy value
    resolved against ``sys.exc_info()``. Returns ``None`` when *value* does
    not represent an exception or no exception is currently being handled.
    """
    if isinstance(value, BaseException):
        return (value.__class__, value, value.__traceback__)
    if isinstance(value, tuple) and len(value) == 3:
        cls, exc, tb = value
        if (
            isinstance(cls, type)
            and issubclass(cls, BaseException)
            and isinstance(exc, BaseException)
            and (tb is None or isinstance(tb, TracebackType))
        ):
            return (cls, exc, tb)
    if value:
        live = sys.exc_info()
        if live == (None, None, None):
            return None
        cls, exc, tb = live
        if cls is None or exc is None:
            return None
        return (cls, exc, tb)
    return None


def _safe_type_attr(owner: object, attr: str) -> str:
    """Read a class name attribute (``__name__``/``__qualname__``) safely.

    A hostile class can carry a lone surrogate in the attribute (a legal
    ``str`` no UTF-8 encoder accepts) or raise from a metaclass property on
    the access itself; either defect would kill the very write that reports
    the failure and strand the job. The surrogate is rewritten to its
    backslash form and a raising or non-string value degrades to a constant
    marker, mirroring :func:`safe_str`'s convention.
    """
    try:
        name = getattr(type(owner), attr)
    except BaseException:
        return "<exception type name failed>"
    if not isinstance(name, str):
        try:
            name = str(name)
        except BaseException:
            return "<exception type name failed>"
    return sanitize_surrogates(name)


def safe_type_name(exc: BaseException) -> str:
    """The exception's class name, renderable everywhere it is stored.

    The class name lands in the durable row's ``error_class``, on log lines
    and in span attributes; see :func:`_safe_type_attr` for the defects this
    guards.
    """
    return _safe_type_attr(exc, "__name__")


def safe_traceback_text(exc: BaseException) -> str:
    """``traceback.format_exception`` that cannot raise on a hostile class.

    The formatter reads the exception's identity attributes itself (the
    header line's ``__qualname__``), and a metaclass can raise on that
    access - the render would die inside the failure handler that was
    classifying the exception and strand the row it was reporting. The
    traceback is diagnostic; the classification behind it must survive, so
    a raising render degrades to a constant marker.
    """
    try:
        return "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    except BaseException:
        return "<exception traceback rendering failed>"


def safe_exception_parts(exc_info: _ExcInfoInput) -> dict[str, str] | None:
    """Render structlog-style ``exc_info`` into scrubbed ``exception.*`` parts.

    Returns the same attribute names :func:`record_exception_safe` emits on
    spans (``exception.type`` / ``exception.message`` / ``exception.stacktrace``)
    so both telemetry channels share one scrubbed shape, or ``None`` when
    *exc_info* resolves to nothing (structlog's behavior of leaving the event
    dict without an exception entry).
    """
    resolved = _resolve_exc_info(exc_info)
    if resolved is None:
        return None
    _cls, exc, _tb = resolved
    return {
        "exception.type": _safe_type_attr(exc, "__qualname__"),
        "exception.message": ScrubbedText(sanitize_surrogates(safe_exception_message(exc))),
        "exception.stacktrace": ScrubbedText(
            sanitize_surrogates(_scrub_text(safe_traceback_text(exc)))
        ),
    }


def add_exception_event(span: Span, text: ExceptionText) -> None:
    """Attach *text* to *span* as the OTel semantic-convention ``exception`` event.

    The event shape is the one the conventions define, so backends that
    special-case it still render an exception. The attribute values are
    surrogate-escaped and nothing more: the OTLP exporter
    protobuf-encodes attribute strings, and a lone surrogate in an actor
    exception's text would drop the whole span at export - the attempt's
    own record of its failure must survive the text that describes it.
    NUL handling is the log channel's recipe and stays there; the span
    keeps the raw NUL.
    """
    span.add_event(
        "exception",
        attributes={
            "exception.type": sanitize_surrogates(text.type_name),
            "exception.message": sanitize_surrogates(text.message),
            "exception.stacktrace": sanitize_surrogates(text.stacktrace),
        },
    )


def record_exception_text(span: Span, text: ExceptionText) -> None:
    """Mark *span* failed by *text*: ERROR status described by the message, plus the event.

    The status description is surrogate-escaped like the event's
    attributes, and keeps the raw NUL the same way.
    """
    span.set_status(StatusCode.ERROR, sanitize_surrogates(text.message))
    add_exception_event(span, text)


def record_exception_safe(span: Span, exc: BaseException) -> None:
    """Record *exc* on *span* without leaking row values or credentials.

    The event-only form of :func:`record_exception_text`, for a call site that
    sets the span status itself.
    """
    add_exception_event(span, render_exception(exc))


#: Event-dict field names that conventionally carry exception message text on
#: the log channel. Derived from the log sites in ``src/taskq`` that render
#: exception text into a field (``error=…``, ``error_message=…``, the
#: terminal-write log's ``job_error_message``/``infra_error_message`` …) ,
#: not an automatically exhaustive set: when a new log field is introduced
#: whose value is rendered exception text (``str(exc)``/``repr(exc)``/
#: ``traceback.format_exception``), its name must be added here or the JSON
#: channel ships it unredacted. ``test_log_fields_carrying_exception_text_…``
#: in tests/test_obs_exception_redaction.py guards the ``*error_message``/
#: ``*error_traceback`` suffix family against exactly that drift; values
#: that are classification strings ("deadline_exceeded") pass the scrubbers
#: unchanged, so scrubbing only bites text that genuinely carries exception
#: detail.
EXCEPTION_MESSAGE_FIELDS = frozenset(
    {"error", "error_message", "exc", "job_error_message", "infra_error_message"}
)

#: Event-dict field names that conventionally carry rendered traceback text ,
#: scrubbed line-wise like :func:`render_exception`, without the message-length
#: bound, so the traceback stays diagnostic. Same derivation and guard
#: contract as :data:`EXCEPTION_MESSAGE_FIELDS`.
EXCEPTION_TRACEBACK_FIELDS = frozenset(
    {"error_traceback", "job_error_traceback", "infra_error_traceback"}
)


def scrub_exception_field(field: str, value: object) -> object:
    """Scrub a known exception-bearing log-field value; everything else passes through.

    Exception objects render as the scrubbed safe message (unhandled, they
    reach the orjson fallback and drop the whole log line). Strings in
    message-style fields get the message scrub; strings in traceback-style
    fields get the line-wise stacktrace scrub; both also get the surrogate
    escape, so the line renders under a strict-UTF-8 chain however hostile
    the exception text was. A :class:`ScrubbedText` has already had the
    scrub its type promises - it is not scrubbed a second time, but it IS
    escaped here unconditionally: the escape is idempotent, and a value
    that arrived from a seam predating the escape still closes at the one
    seam every log field passes through. Non-string, non-exception values
    (ints, bools, None) pass through.
    """
    if isinstance(value, BaseException):
        return ScrubbedText(sanitize_surrogates(safe_exception_message(value)))
    if not isinstance(value, str):
        return value
    if isinstance(value, ScrubbedText):
        return ScrubbedText(sanitize_surrogates(value))
    if field in EXCEPTION_TRACEBACK_FIELDS:
        return ScrubbedText(sanitize_surrogates(_scrub_text(value)))
    return ScrubbedText(sanitize_surrogates(_bound_message(_scrub_text(value))))
