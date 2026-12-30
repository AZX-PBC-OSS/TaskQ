"""Credential- and PII-safe exception text for telemetry, durable errors, and probes.

Telemetry spans and JSON log lines leave the trust boundary for whatever
backend is configured (Azure Monitor / Application Insights, an OTLP
collector, a vendor SaaS), so exception text must be scrubbed before it goes
there -- the same discipline :func:`taskq._dsn.dsn_host` already applies to
logs, which the span path bypassed entirely. The same scrubbed text also feeds
worker durable error rows, readiness ``/ready`` bodies, and admin detail
views, so every boundary that reports an exception uses the same redaction
discipline.

Five concrete leaks, all verified by execution rather than assumed:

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
* **Session cookies in header-bearing text.** A ``Cookie:``/``Set-Cookie:``
  header VALUE is a bearer credential for the admin surface -- TaskQ's own
  ``taskq_session``, ``taskq_csrf_token``, ``taskq_oidc_state`` and
  ``taskq_saml_request`` cookies, and any vendor cookie an upstream service
  set -- and it reaches exception text wherever a request is echoed: a
  driver's HTTP repr, an SDK's request dump, or a diagnosis written by hand.
  The ``cookie_headers`` rule masks it in bare HTTP, JSON/repr, and
  escaped-JSON frames alike, anchored on an RFC 6265 ``<cookie-name>=`` pair
  so prose (``cookie: missing from request``) and non-cookie values survive.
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
  ``X-Amz-Signature=``/``Signature=``/``sig=`` values. OAuth names, JWTs,
  presigned-URL signatures, and framed and bare scheme words are all
  ``tors.scrub_log_text`` rules (see :func:`_scrub_text` for the composition).

  Stated limits, so the next reader knows they are decisions rather than
  gaps: a token whose header name was corrupted by homoglyphs is not caught
  (the masks are literal, and a corrupted name is not the header the
  credential was sent under); an opaque credential appearing with NEITHER a
  scheme word nor a token name around it is not caught (masking arbitrary
  long strings would over-redact diagnostics); a bare scheme word whose value
  carries no digit rides -- that shape guard is what keeps the common nouns
  "token"/"basic" out of honest prose, and it costs a digit-free, single-case
  value, including TaskQ's own bearer tokens because
  ``taskq._token_auth.validate_bearer_token_value`` imposes no length or digit
  floor. Cookie masking covers ``Cookie:``/``Set-Cookie:`` header frames only
  (not raw Python cookie dicts, bare JSON cookie keys, or ``Set-Cookie2:``).
  The JWT rule is ``eyJ``-strict (the JOSE-header prefix), so it leaves
  dotted hostnames alone -- narrower than the conservative three-segment Python
  shape it replaces, which masked a hostname whose three labels were each 16+
  base64url chars.
* **Rejected Pydantic and dotenvmodel validation inputs.** ``str()`` of a
  ``pydantic.ValidationError`` embeds ``input_value=...`` (which can carry
  raw payloads, PII, or credentials) and ``errors.pydantic.dev`` URLs, and
  ``str()`` of a ``dotenvmodel`` validation/coercion error (such as
  ``TypeCoercionError``, ``ConstraintViolationError``, or
  ``MultipleValidationErrors``) echoes raw environment values on both its
  ``Value:`` and ``Error:`` lines. :func:`safe_str`,
  :func:`safe_traceback_text`, and :func:`render_exception` always render
  ``ValidationError``, ``PayloadValidationError``, and ``dotenvmodel``
  validation errors input-free at any depth in a ``__cause__``/``__context__``
  chain or ``BaseExceptionGroup``, retaining only structural diagnostics
  (model title and ``loc``/``msg``/``type``, or env-var/field identity and
  error class).

Scope, deliberately narrow: only ``DETAIL`` is dropped. ``HINT`` is Postgres's
suggested fix and ``CONTEXT`` is the PL/pgSQL call stack -- both structural,
neither quotes a row value, and neither needs deletion for privacy's
sake. Dropping them leaves an operator with a constraint name and nothing else.

The DETAIL drop is switchable off by :func:`set_exception_redaction_enabled`
(``TASKQ_EXCEPTION_REDACTION_ENABLED=false``) for advanced debugging, and the
worker warns loudly at startup when it is. Credential masking and Pydantic
validation-input stripping are not switchable: no debugging case justifies
shipping a password, token, or rejected validation payload to durable error
columns or a telemetry vendor.

Note ``opentelemetry``'s ``Span.record_exception`` always derives
``exception.message`` from ``str(exception)`` with no hook to override it,
which is why this module emits its own ``exception`` event instead of calling
it.
"""

from __future__ import annotations

import sys
import traceback
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import TracebackType
from typing import TYPE_CHECKING, Final, cast

from opentelemetry.trace import StatusCode
from tors import SECRET_RULES_DEFAULT, CompiledRedactor, Rule, scrub_log_text, scrub_secrets

from taskq._json import sanitize_nul_str, sanitize_surrogates

if TYPE_CHECKING:
    from dotenvmodel import (
        MultipleValidationErrors as DotEnvMultipleValidationErrors,
    )
    from dotenvmodel import (
        ValidationError as DotEnvValidationError,
    )
    from opentelemetry.trace import Span
    from pydantic import ValidationError
    from tors import LogRuleName, SecretRuleName

__all__ = [
    "EXCEPTION_MESSAGE_FIELDS",
    "EXCEPTION_TRACEBACK_FIELDS",
    "ExceptionText",
    "ScrubbedText",
    "add_exception_event",
    "mask_credentials",
    "mask_credentials_only",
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

#: Rules handed to ``tors.scrub_secrets``: ``tors.SECRET_RULES_DEFAULT``
#: (the upstream default high-precision vendor and token families) plus
#: truncated PEM blocks -- a key read only part-way through.
#: ``github_legacy_token`` is deliberately not selected: it matches every bare
#: 40-hex run, so it would rewrite git commit SHAs and SHA-1 digests that
#: appear in exception text.
_TORS_SECRET_RULES: Final[tuple[SecretRuleName, ...]] = (
    *SECRET_RULES_DEFAULT,
    "pem_key_truncated",
)

#: Rules handed to ``tors.scrub_log_text`` for Postgres DETAIL lines and
#: the credential grammars it owns (one GIL-detached Rust pass), grouped by
#: related rule for readability (``tors.scrub_log_text`` itself enforces
#: canonical execution order, such as ``uri_userinfo`` before
#: ``pg_detail_lines``, and bounded fixed-point iteration regardless of
#: caller tuple order). ``auth_headers_strict`` and ``api_key_headers``
#: are selected alongside ``auth_headers``: the strict rule closes Digest,
#: Hawk, ApiKey, AWS4-HMAC-SHA256, unknown-scheme, schemeless, and
#: malformed-quote ``Authorization:`` leaks, while ``auth_headers`` keeps
#: bare ``Bearer``/``Token``/``Basic`` values scrubbed when no header name
#: is present. For structured AWS4, ApiKey, Digest, and Hawk headers,
#: ``auth_headers_strict`` replaces the whole credential payload after
#: ``scrub_secrets`` has run, dropping any ``~<12-hex>`` correlation token
#: and non-secret identity or scope fields (such as ``Credential``,
#: ``SignedHeaders``, ``username=``, and ``realm=``) in favor of
#: fail-closed masking. The remaining ``tors.LOG_RULES_ALL`` names are
#: deliberately left out, each for its own reason:
#:
#: * ``secret_tokens`` -- redundant: ``scrub_secrets`` already ran and wrote
#:   its ``<head>~<12-hex>`` correlation tokens. (Running the rule does NOT
#:   rewrite those tokens; the cost of adding it is that a token
#:   ``scrub_secrets`` missed would become a bare ``***``, losing the
#:   correlation form triage reads.)
#: * ``uri_query_creds`` -- subsumed by ``uri_query_creds_extended``.
#: * ``uri_query_creds_bare`` -- re-matches values ``scrub_secrets`` already
#:   masked and swallows the delimiter and text after it, so
#:   ``secret=***;next=2`` becomes ``secret=***``: the mask destroys the
#:   diagnostic context it was added to protect.
#: * ``pem_key_truncated`` -- already selected by ``_TORS_SECRET_RULES`` for
#:   ``scrub_secrets``.
#: * ``uri_userinfo_full`` -- masks the whole userinfo, so
#:   ``postgresql://taskq:***@host`` degenerates to ``postgresql://***@host``
#:   and an auth failure no longer says which role (``app``, ``migrator``, a
#:   Vault dynamic role) could not connect. ``uri_userinfo`` masks the
#:   password and keeps the username, which is the diagnostic half.
#: * ``uri_userinfo_passwordless`` -- the same loss for a passwordless DSN:
#:   ``postgresql://taskq@db.internal:5432/taskq`` would become
#:   ``postgresql://***@db.internal:5432/taskq``, hiding the role a
#:   peer/IAM/AAD connection authenticated as.
#: * ``bare_bearer`` -- rewrites diagnostic phrases such as
#:   ``Bearer TokenExpired`` and ``Bearer OAuth2`` into ``Bearer ***``, so the
#:   error text stops naming the condition. It no longer steals an
#:   ``access_token=`` anchor from ``oauth_tokens`` and no longer rewrites RFC
#:   6750 ``WWW-Authenticate: Bearer realm="admin"`` -- ``tors 0.25.0`` fixed
#:   both -- but the diagnostic rewrite alone is still too expensive.
#: * ``bare_bearer_strict`` -- the same trade: it still rewrites benign
#:   error prose such as ``Bearer TokenExpired`` and ``Bearer credentials
#:   missing`` into ``Bearer ***``, hiding the condition an operator needs.
#: * ``auth_headers_extended`` -- its opaque-token branch rewrites the
#:   ``<head>~<12-hex>`` correlation token ``scrub_secrets`` writes
#:   (``Authorization: Bearer~72035ff4e252`` becomes ``Authorization: ***``),
#:   so the token an operator greps across log lines is destroyed.
#:
#: Fail-closed limits of the adopted strict rules: ``auth_headers_strict``
#: masks opaque or non-credential ``Authorization:`` values whole and can
#: consume a glued tail after a correlation token (while keeping boundary
#: tails such as ``status=500``). ``api_key_headers`` consumes trailing
#: text after both header values and ``?api_key=`` query values unless an
#: explicit boundary follows, such as a logfmt ``key=value`` field, ``;``,
#: ``&``, quotes, a closing ``)``, or a newline (header-tail and query-tail
#: behavior tracked in ``AZX-PBC-OSS/tors#540`` and ``#541``).
#:
#: The tuple stays explicit rather than derived from ``LOG_RULES_ALL`` so a
#: rule a future ``tors`` adds cannot silently widen over-redaction of
#: exception diagnostics; ``test_log_rules_cover_the_tors_log_catalogue``
#: pins the exact set difference, forcing a deliberate review.
_TORS_LOG_RULES_WITH_DETAIL: Final[tuple[LogRuleName, ...]] = (
    "uri_userinfo",
    "pg_detail_lines",
    "auth_headers",
    "auth_headers_strict",
    "cookie_headers",
    "api_key_headers",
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

#: The AWS secret access key credential family upstream covers only in
#: ``=``-delimited ``aws_secret_access_key=...`` forms:
#: ``uri_query_creds_extended`` and ``libpq_conninfo_creds`` own query and
#: conninfo assignments, but an AWS STS response, a boto credential dict, a
#: JSON body, an SDK config repr, or an interpolated message delimits it with
#: ``:`` or quotes, and often drops the ``aws_`` prefix (``SecretAccessKey``,
#: ``secretAccessKey``, ``secret_access_key``). ``oauth_tokens`` owns the
#: OAuth/OpenID names (``client_secret`` included) in every shape, so this is
#: the one credential family TaskQ widens beyond upstream's rules. The quote
#: modes are disjoint and tors's replacement preserves the lane's framing, so
#: one rule masks every shape without corrupting quoted text. This lane runs
#: after ``scrub_log_text``: its unquoted, space-allowing match could otherwise
#: consume an escaped line break and the following ``Authorization:`` or
#: ``DETAIL:`` framing, and the native query/conninfo rules already normalize
#: the ``=``-delimited forms (including ``aws_secret_access_key='…'``) before
#: this lane masks the remaining unanchored shapes.
#:
#: Both ``aws_secret_access_key`` and ``secret_access_key`` are registered with
#: trailing-segment matching plus camelCase and separator equivalence, so the
#: secret is masked across AWS API/STS/boto and SDK spellings
#: (``SecretAccessKey``, ``secretAccessKey``, ``secret_access_key``,
#: ``aws_secret_access_key``, ``awsSecretAccessKey``, ``AwsSecretAccessKey``,
#: ``aws-secret-access-key``, ``aws.secret.access.key``, and trailing-segment
#: names such as ``my_aws_secret_access_key``). Because matching stays anchored
#: on trailing whole segments, different settings such as
#: ``aws_secret_access_key_id``, ``aws_secret_access_key_file``,
#: ``awsSecretAccessKeyExpiry``, ``aws_secret_access_keyed``, and
#: ``awssecretaccesskey`` ride untouched.
#:
#: No ``max_input_chars``: this runs on the never-raise failure path, where
#: ``"throw"`` would defeat the guard and ``"redact"`` would collapse an
#: unusually large legitimate message into a single mask.
_AWS_SECRET_ACCESS_KEY_REDACTOR: Final[CompiledRedactor] = CompiledRedactor(
    [
        Rule.kv(
            "aws_secret_access_key",
            ("aws_secret_access_key", "secret_access_key"),
            anchors=(),
            allow_spaces=True,
            quote_modes=("double", "single", "json_escaped", "unquoted"),
            key_match="segment",
            split_camel_case=True,
            separator_equivalence=True,
        )
    ]
)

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
    channel -- they share :func:`_scrub_with_log_rules`, so the toggle cannot
    be applied to one and not the other. It does not disable any credential
    mask.
    """
    global _redaction_enabled
    _redaction_enabled = enabled


def _scrub_with_log_rules(text: str, log_rules: tuple[LogRuleName, ...]) -> str:
    """Run the shared scrub pipeline with *log_rules* as the tors log chain.

    Each stage is the identity on text it has nothing to do with, so clean
    text comes back as the caller's own object:

    1. Lone surrogates are escaped -- TaskQ's ``\\udcff`` diagnostic form,
       and defense in depth ahead of ``tors``'s surrogate-total argument
       boundary. ASCII needs no check; other valid Unicode is probed with a
       strict UTF-8 encode, so only text that really carries a surrogate
       pays for an escaped replacement string.
    2. ``tors.scrub_secrets`` rewrites recognized vendor secret-key material
       and marker-scoped bearer JWTs (truncated PEM keys included) into
       ``<head>~<12-hex>`` correlation tokens.
    3. The canonical ``tors.scrub_log_text`` chain runs with *log_rules*:
       it drops Postgres DETAIL lines when ``pg_detail_lines`` is selected
       (the ``_redaction_enabled`` toggle's only effect) and masks URI
       userinfo and libpq credentials, authorization scheme values
       (including strict fail-closed Digest, Hawk, ApiKey, and AWS4
       headers), ``Cookie:``/``Set-Cookie:`` and API-key header values,
       OAuth token fields (backslash-escaped values included), ``eyJ``-led
       JWTs and presigned-URL signatures. Its combined fixed point is
       significant: credential rules can rewrite an escaped DETAIL marker,
       so a separate post-mask DETAIL drop is not equivalent.
    4. One ``Rule.kv`` lane masks ``aws_secret_access_key`` in the
       unanchored shapes no native rule covers -- see
       :data:`_AWS_SECRET_ACCESS_KEY_REDACTOR`. Running it after the log
       chain keeps its unquoted, space-allowing match from consuming an
       escaped line break and the next marker's framing.

    All Rust passes run unconditionally without a hand-maintained Python
    prefilter so newly added upstream secret families are never bypassed.
    """
    original = text
    # Why base "str" dispatch on every gate below: a CPython ``__str__`` may
    # return a ``str`` SUBCLASS, and an actor's exception class is the actor
    # author's code, so an overridden ``isascii``/``encode`` could skip the
    # surrogate escape and raise out of the failure path. The gates decide
    # what the text IS, so they read it as a plain ``str``.
    if not str.isascii(text):
        try:
            str.encode(text, "utf-8")
        except UnicodeEncodeError:
            text = sanitize_surrogates(text)
    text = scrub_secrets(text, rules=_TORS_SECRET_RULES)
    scrubbed = scrub_log_text(text, rules=log_rules)
    scrubbed = _AWS_SECRET_ACCESS_KEY_REDACTOR.scrub(scrubbed)
    # Restore the caller's object when every pass is a no-op. Base str equality
    # is deliberate: a subclass's overridden __eq__ must not be able to vote
    # changed (and possibly still secret-bearing) text back in.
    return original if scrubbed is original or str.__eq__(scrubbed, original) is True else scrubbed


def _scrub_credentials(text: str) -> str:
    """Mask every credential family in *text*, leaving all other text alone.

    The credential half of :func:`_scrub_text`, on its own, for the surfaces
    that must keep Postgres ``DETAIL:`` row values: the durable
    ``error_traceback`` column and the authenticated admin traceback view,
    both inside the trust boundary. It shares :func:`_scrub_with_log_rules`
    with :func:`_scrub_text`; the only difference is that the
    ``tors.scrub_log_text`` chain runs with the DETAIL drop switched off
    (``_TORS_LOG_RULES_CREDS_ONLY``).
    """
    return _scrub_with_log_rules(text, _TORS_LOG_RULES_CREDS_ONLY)


def _scrub_text(text: str) -> str:
    """Drop Postgres DETAIL lines and mask every credential family in *text*.

    Runs :func:`_scrub_with_log_rules` with the combined rule tuple while
    ``_redaction_enabled`` is true, and the credential-only tuple when the
    toggle is off.
    """
    rules = _TORS_LOG_RULES_WITH_DETAIL if _redaction_enabled else _TORS_LOG_RULES_CREDS_ONLY
    return _scrub_with_log_rules(text, rules)


def mask_credentials(text: str) -> str:
    """Apply :func:`_scrub_text` to a plain string crossing a trust boundary.

    Runs surrogate sanitization, vendor-secret scrubbing (``tors.scrub_secrets``),
    and ``tors.scrub_log_text`` (URI userinfo, extended URI query credentials,
    libpq conninfo passwords, authorization scheme values including strict
    fail-closed Digest, Hawk, ApiKey, and AWS4 header masking, ``Cookie:`` and
    ``Set-Cookie:`` header values, ``X-API-Key``/``x-goog-api-key`` style
    API-key headers, OAuth token fields, JWTs, presigned-URL signatures),
    plus the unanchored ``aws_secret_access_key`` name upstream leaves to
    its ``=``-delimited rules.
    Note: lone UTF-16 surrogates are backslash-escaped before crossing into
    Rust, so callers checking ``masked != raw`` must treat that as "modified by
    sanitization or credential masking".
    """
    return _scrub_text(text)


def mask_credentials_only(text: str) -> str:
    """Apply the credential half of :func:`mask_credentials`, keeping DETAIL lines.

    The mask for durable and admin traceback surfaces that stay inside the
    trust boundary and must keep Postgres ``DETAIL:`` row values for the
    operator: every credential family :func:`mask_credentials` masks is
    masked here too (credential masking is not switchable), while the
    ``DETAIL:`` drop -- the only part of the scrub the
    ``TASKQ_EXCEPTION_REDACTION_ENABLED`` toggle governs -- is left to
    :func:`mask_credentials`.
    """
    return _scrub_credentials(text)


def set_exception_message_max_chars(limit: int) -> None:
    """Set the module-level bound on scrubbed message text.

    Mirrors :func:`set_exception_redaction_enabled`: a module global set once
    at worker startup, so the obs layer needs no import of settings.
    """
    global _max_message_chars
    _max_message_chars = limit


def _escaped_char_len(char: str) -> int:
    """Length of *char* after the NUL and lone-surrogate escapes."""
    if char == "\x00":
        return len("\\x00")
    codepoint = ord(char)
    if 0xD800 <= codepoint <= 0xDFFF:
        return len(char.encode("utf-8", "backslashreplace"))
    return 1


def _bound_message(text: str) -> str:
    """Strip and length-bound scrubbed message text.

    Reports the dropped character count, matching ``_truncate_traceback`` in
    the admin UI, a bare "...[truncated]" hides how much is missing, so an
    operator cannot tell whether raising the bound would help.

    The retained prefix is measured after the NUL and lone-surrogate escapes
    that :meth:`ScrubbedText.nul_escaped` and ``log_escaped`` apply, so those
    expansions cannot push the kept text past the configured limit and leave
    a later column cap to cut it without this marker. The message itself
    keeps raw NULs for the span channel; callers that cross a durable or log
    boundary apply the escape afterwards. The remainder marker is appended
    after the retained prefix, matching the admin UI's traceback truncation.
    """
    text = str.strip(text)
    if not text:
        return text
    escaped_total = 0
    for char in text:
        escaped_total += _escaped_char_len(char)
    if escaped_total <= _max_message_chars:
        return text
    kept = 0
    used = 0
    for char in text:
        width = _escaped_char_len(char)
        if used + width > _max_message_chars:
            break
        used += width
        kept += 1
    remaining = len(text) - kept
    return text[:kept] + f"... ({remaining} more characters)"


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
    renders once and hands each sink its surface-specific text rather than the
    exception.

    ``raw_stacktrace`` is the durable traceback: validation-input-free and
    credential-masked, but Postgres DETAIL row values are kept (the durable
    row lives inside the trust boundary and the operator needs them).
    ``stacktrace`` is the telemetry rendering of that same exception, with
    credentials masked and DETAIL lines dropped by the combined scrub.
    """

    type_name: str
    """``__qualname__`` of the exception class, as OTel's ``exception.type``."""

    raw_stacktrace: str
    """Rendered traceback: ``traceback.format_exception`` output for ordinary
    exceptions, with ``pydantic.ValidationError`` input values redacted across
    the whole chain, input-free field diagnostics (``loc``/``type``/``msg``)
    appended for validation failures, and every credential family masked.
    Postgres ``DETAIL:`` row values are kept for the durable error row inside
    the trust boundary -- use ``stacktrace`` for any sink that leaves it."""

    message: ScrubbedText
    """``str(exc)`` scrubbed and length-bounded -- see :func:`safe_exception_message`."""

    stacktrace: ScrubbedText
    """The same original rendering for telemetry, credential-masked and with
    Postgres DETAIL lines dropped by the combined scrub, never length-bounded."""


def render_exception(exc: BaseException) -> ExceptionText:
    """Render *exc* once and scrub each reporting surface's text.

    A traceback's final line is the exception repr, so the same DETAIL text
    and credential text reappear there if it is not scrubbed. Chained causes
    are included, so each of their messages needs the same treatment -- hence
    scrubbing the rendered string rather than only the head exception.
    ``pydantic.ValidationError`` is the one class whose repr carries rejected
    input: ``safe_traceback_text`` renders it (and any
    ``PayloadValidationError``) input-free at every chain depth, keeping the
    field diagnostics. The durable traceback gets the credential-only pass.
    Telemetry gets the combined credential-and-DETAIL fixed-point pass on the
    original rendering, not on the already-masked durable text: credential
    rules can rewrite escaped DETAIL markers, so deriving telemetry from the
    durable text can leave row values behind. The two surfaces therefore pay
    one credential scan each; correctness requires the separate passes.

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
        raw_stacktrace=_scrub_credentials(raw_stacktrace),
        # Why safe_str: the exception is uncontrolled (an actor raises it);
        # a __str__ that raises must degrade to the constant marker, not
        # convert inside the handler that was classifying it.
        message=ScrubbedText(_bound_message(_scrub_text(safe_str(exc)))),
        # Why the combined scrub on the original rendering: its fixed point
        # removes escaped DETAIL payloads that a post-mask drop can miss.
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
    classification that was running. A ``pydantic.ValidationError`` renders
    through an input-free summary (model title plus sanitized field
    diagnostics) rather than its repr, which embeds ``input_value=...`` and
    the errors.pydantic.dev URL; this closes the message channel the same way
    the traceback channel is closed. Unlike :func:`safe_exception_message`
    this is otherwise the RAW text (no scrub, no bound) - call sites that
    derive stored/log fields from it apply their own guards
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
        from dotenvmodel import (
            MultipleValidationErrors as DotEnvMultipleValidationErrors,
        )
        from dotenvmodel import (
            ValidationError as DotEnvValidationError,
        )
        from pydantic import ValidationError

        if isinstance(exc, ValidationError):
            return _pydantic_validation_summary(exc)
        if isinstance(exc, (DotEnvValidationError, DotEnvMultipleValidationErrors)):
            return _dotenvmodel_validation_summary(exc)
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


def _validation_diagnostic_lines(errors: Sequence[Mapping[str, object]]) -> list[str]:
    """Render input-free field diagnostics (``loc``, ``msg``, ``type``), indented.

    Reads only those three keys: a ``PayloadValidationError`` accepts a
    caller-populated ``validation_errors`` list, so a stray ``input``/``url``
    entry must never reach a sink even though pydantic's own
    ``errors(include_url=False, include_input=False)`` already excludes them.
    ``str(exc)`` cannot be used instead: it renders ``input_value=...`` and
    the doc URL for every failure.
    """
    lines: list[str] = []
    for error in errors:
        loc = error.get("loc")
        if isinstance(loc, (tuple, list)):
            field = ".".join(str(part) for part in cast("Sequence[object]", loc))
        elif loc is None:
            field = ""
        else:
            field = str(loc)
        message = str(error.get("msg", "") or "")
        kind = str(error.get("type", "") or "")
        rendered = f"    {field}: {message}" if field else f"    {message}"
        if kind:
            rendered = f"{rendered} [type={kind}]"
        lines.append(rendered)
    return lines


def _pydantic_validation_summary(exc: ValidationError) -> str:
    """Input-free summary of a raw pydantic ``ValidationError``.

    ``str(exc)`` renders every failure's ``input_value=...`` and the
    errors.pydantic.dev URL, so it must never reach a sink. The model title
    plus sanitized field diagnostics stays actionable without the value.
    """
    lines = [exc.title]
    lines.extend(_validation_diagnostic_lines(exc.errors(include_url=False, include_input=False)))
    return "\n".join(lines)


def _dotenvmodel_error_line(exc: DotEnvValidationError) -> str:
    """Render one dotenvmodel ``ValidationError`` without echoing raw env input.

    ``str(exc)`` emits both ``Value: ...`` and ``Error: ...``; coercion and
    validator failures routinely quote the rejected raw value inside
    ``error_msg`` (for example ``invalid literal for int() with base 10:
    '<raw>'``), so only the error class, env-var/field identity, and safe
    metadata are included. ``error_msg`` is preserved only when
    ``safe_message is True`` (dotenvmodel's explicit opt-in certifying
    secret-free validator prose).
    """
    from dotenvmodel import (
        ConstraintViolationError,
        MissingFieldError,
        TypeCoercionError,
        UnknownFieldError,
    )

    class_name = safe_type_name(exc)
    env_var = exc.env_var_name or exc.field_name or "<unknown>"
    field_name = exc.field_name
    subject = (
        f"{env_var} (field '{field_name}')" if field_name and field_name != env_var else env_var
    )

    if isinstance(exc, MissingFieldError):
        return f"{class_name}: {subject}: required field is not set"
    if isinstance(exc, UnknownFieldError):
        return f"{class_name}: {env_var}: unknown environment variable"
    if exc.safe_message is True and exc.error_msg:
        return f"{class_name}: {subject}: {exc.error_msg}"
    if isinstance(exc, TypeCoercionError):
        return f"{class_name}: {subject} failed type coercion"
    if isinstance(exc, ConstraintViolationError):
        constraint = getattr(exc, "constraint", None)
        if isinstance(constraint, str) and constraint:
            return f"{class_name}: {subject} violated constraint ({constraint})"
        return f"{class_name}: {subject} failed constraint validation"
    return f"{class_name}: {subject} failed validation"


def _dotenvmodel_validation_summary(
    exc: DotEnvValidationError | DotEnvMultipleValidationErrors,
) -> str:
    """Input-free summary of a dotenvmodel validation or coercion error."""
    from dotenvmodel import MultipleValidationErrors as DotEnvMultipleValidationErrors

    if isinstance(exc, DotEnvMultipleValidationErrors):
        lines = [
            f"{safe_type_name(exc)}: configuration validation failed with {len(exc.errors)} error(s)"
        ]
        for err in exc.errors:
            lines.append(f"    {_dotenvmodel_error_line(err)}")
        return "\n".join(lines)
    return _dotenvmodel_error_line(exc)


class _SanitizedExceptionView(BaseException):
    """Input-free exception stand-in handed to ``traceback.TracebackException``.

    Carries a pre-rendered safe message and the original exception's
    ``__notes__`` without chain links so ``TracebackException`` captures the
    exact class name, notes, and formatting rules without calling ``str()`` on
    a raw ``pydantic.ValidationError``.
    """

    def __init__(self, message: str, notes: object) -> None:
        super().__init__(message)
        self._sanitized_message = message
        if notes is not None:
            self.__notes__ = notes  # type: ignore[assignment]  # Why: mirrors CPython's untyped __notes__ attribute so TracebackException renders or guards it identically.

    def __str__(self) -> str:
        return self._sanitized_message


def _safe_notes(exc: BaseException) -> object:
    """Read ``exc.__notes__`` without letting a hostile getter raise."""
    try:
        return getattr(exc, "__notes__", None)
    except BaseException as err:
        return [f"Ignored error getting __notes__: {safe_repr(err)}"]


def _sanitized_validation_message(exc: BaseException) -> str | None:
    """Return an input-free message for validation errors, or ``None`` otherwise."""
    from dotenvmodel import (
        MultipleValidationErrors as DotEnvMultipleValidationErrors,
    )
    from dotenvmodel import (
        ValidationError as DotEnvValidationError,
    )
    from pydantic import ValidationError

    from taskq.exceptions import PayloadValidationError

    if isinstance(exc, ValidationError):
        return _pydantic_validation_summary(exc)
    if isinstance(exc, (DotEnvValidationError, DotEnvMultipleValidationErrors)):
        return _dotenvmodel_validation_summary(exc)
    if isinstance(exc, PayloadValidationError):
        errors = exc.validation_errors
        if not errors and isinstance(exc.__cause__, ValidationError):
            errors = exc.__cause__.errors(include_url=False, include_input=False)
        diag_lines = _validation_diagnostic_lines(errors)
        if diag_lines:
            return "\n".join([safe_str(exc), *diag_lines])
        return safe_str(exc)
    return None


def _chain_reaches_validation_error(exc: BaseException) -> bool:
    """True when any exception reachable from *exc* is a validation error.

    Walks ``__cause__``, ``__context__`` (respecting ``__suppress_context__``)
    and ``BaseExceptionGroup.exceptions`` with cycle detection, so the fast
    path below is only skipped when sanitization would actually change the
    rendered output.
    """
    from dotenvmodel import (
        MultipleValidationErrors as DotEnvMultipleValidationErrors,
    )
    from dotenvmodel import (
        ValidationError as DotEnvValidationError,
    )
    from pydantic import ValidationError

    from taskq.exceptions import PayloadValidationError

    seen: set[int] = set()
    stack: list[BaseException] = [exc]
    while stack:
        node = stack.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        if isinstance(
            node,
            (
                ValidationError,
                PayloadValidationError,
                DotEnvValidationError,
                DotEnvMultipleValidationErrors,
            ),
        ):
            return True
        if node.__cause__ is not None:
            stack.append(node.__cause__)
        if not node.__suppress_context__ and node.__context__ is not None:
            stack.append(node.__context__)
        if isinstance(node, BaseExceptionGroup):
            stack.extend(cast("tuple[BaseException, ...]", node.exceptions))
    return False


def _replace_if_validation_node(
    te: traceback.TracebackException,
    exc: BaseException,
    *,
    exc_cls: type[BaseException],
) -> traceback.TracebackException:
    """Replace *te* with an input-free ``TracebackException`` when *exc* is a validation error.

    Uses only public ``traceback.TracebackException`` APIs and chain attributes
    (``stack``, ``__cause__``, ``__context__``, ``__suppress_context__``,
    ``exceptions``) so CPython's ``__notes__``, repeated-member handling,
    ``max_group_width``, and ``max_group_depth`` semantics apply unchanged.
    """
    from dotenvmodel import (
        MultipleValidationErrors as DotEnvMultipleValidationErrors,
    )
    from dotenvmodel import (
        ValidationError as DotEnvValidationError,
    )
    from pydantic import ValidationError

    from taskq.exceptions import PayloadValidationError

    message = _sanitized_validation_message(exc)
    if message is None:
        return te

    view = _SanitizedExceptionView(message, _safe_notes(exc))
    sanitized = traceback.TracebackException(exc_cls, view, None, compact=True)
    sanitized.stack = te.stack
    sanitized.__cause__ = te.__cause__
    sanitized.__context__ = te.__context__
    sanitized.__suppress_context__ = te.__suppress_context__
    sanitized.exceptions = te.exceptions

    # A dotenvmodel validation/coercion error chains the raw coercion or
    # validator exception (e.g. ``ValueError: invalid literal for int(): '<raw>'``)
    # on ``__cause__``/``__context__``; drop that inner chain unless the error
    # explicitly opted into ``safe_message=True``.
    if isinstance(exc, DotEnvMultipleValidationErrors) or (
        isinstance(exc, DotEnvValidationError) and exc.safe_message is not True
    ):
        sanitized.__cause__ = None
        sanitized.__context__ = None
        sanitized.__suppress_context__ = True

    # A PayloadValidationError already summarizes its direct pydantic cause in
    # its own block; suppress that direct cause unless it carries notes or a
    # deeper chain (intentionally omitting the raw validation call site's
    # frames to avoid duplicate failure text).
    if (
        isinstance(exc, PayloadValidationError)
        and isinstance(exc.__cause__, ValidationError)
        and sanitized.__cause__ is not None
        and sanitized.__cause__.__cause__ is None
        and sanitized.__cause__.__context__ is None
        and not _safe_notes(exc.__cause__)
    ):
        sanitized.__cause__ = None
        sanitized.__suppress_context__ = True

    return sanitized


def _sanitize_traceback_exception(
    root_te: traceback.TracebackException,
    root_exc: BaseException,
    *,
    root_cls: type[BaseException],
) -> traceback.TracebackException:
    """Walk *root_te* and *root_exc* iteratively, sanitizing every validation node."""
    sanitized_root = _replace_if_validation_node(root_te, root_exc, exc_cls=root_cls)
    visited: set[int] = set()
    stack: list[tuple[traceback.TracebackException, BaseException]] = [(sanitized_root, root_exc)]
    while stack:
        te, exc = stack.pop()
        if id(te) in visited:
            continue
        visited.add(id(te))
        if te.__cause__ is not None and exc.__cause__ is not None:
            cause_exc = exc.__cause__
            te.__cause__ = _replace_if_validation_node(
                te.__cause__, cause_exc, exc_cls=type(cause_exc)
            )
            stack.append((te.__cause__, cause_exc))
        if te.__context__ is not None and exc.__context__ is not None:
            ctx_exc = exc.__context__
            te.__context__ = _replace_if_validation_node(
                te.__context__, ctx_exc, exc_cls=type(ctx_exc)
            )
            stack.append((te.__context__, ctx_exc))
        if te.exceptions is not None and isinstance(exc, BaseExceptionGroup):
            children = cast("tuple[BaseException, ...]", exc.exceptions)
            new_children: list[traceback.TracebackException] = []
            for child_te, child_exc in zip(te.exceptions, children, strict=True):
                replaced = _replace_if_validation_node(child_te, child_exc, exc_cls=type(child_exc))
                new_children.append(replaced)
                stack.append((replaced, child_exc))
            te.exceptions = new_children
    return sanitized_root


def _format_exception_traceback(
    cls: type[BaseException], exc: BaseException, tb: TracebackType | None
) -> str:
    """Format one exception, sanitizing validation errors anywhere in its chain.

    The fast path (no ``pydantic.ValidationError`` / ``PayloadValidationError``
    reachable) delegates to ``traceback.format_exception(..., chain=True)``, so
    ordinary exception formatting stays byte-identical. Otherwise a
    ``traceback.TracebackException`` tree is built with CPython's own bounds,
    notes, and group semantics, and every validation-error node is replaced
    with an input-free view before rendering.
    """
    if not _chain_reaches_validation_error(exc):
        return "".join(traceback.format_exception(cls, exc, tb, chain=True))
    root_te = traceback.TracebackException(cls, exc, tb, compact=True)
    sanitized_te = _sanitize_traceback_exception(root_te, exc, root_cls=cls)
    return "".join(sanitized_te.format(chain=True))


def safe_traceback_text(exc: BaseException) -> str:
    """``traceback.format_exception`` that cannot raise on a hostile class.

    The returned traceback keeps Postgres DETAIL row values for TaskQ's
    durable error rows inside the trust boundary, but it is **not** verbatim
    for validation errors: a ``pydantic.ValidationError`` at any chain depth
    is rendered input-free (field diagnostics kept), and a
    ``PayloadValidationError``'s rejected-input carry is never printed. For
    log or telemetry channels, use the scrubbed ``message`` / ``stacktrace``
    fields from :func:`render_exception` (never its ``raw_stacktrace``), or
    :func:`safe_exception_parts`.

    The formatter reads the exception's identity attributes itself (the
    header line's ``__qualname__``), and a metaclass can raise on that
    access - the render would die inside the failure handler that was
    classifying the exception and strand the row it was reporting. The
    traceback is diagnostic; the classification behind it must survive, so
    a raising render degrades to a constant marker.
    """
    try:
        return _format_exception_traceback(type(exc), exc, exc.__traceback__)
    except BaseException:
        return "<exception traceback rendering failed>"


def safe_exception_parts(exc_info: _ExcInfoInput) -> dict[str, str] | None:
    """Render structlog-style ``exc_info`` into scrubbed ``exception.*`` parts.

    Accepts every shape a structlog event dict can carry on ``exc_info``:
    ``True`` (or any other truthy non-exception value, resolved against the
    live ``sys.exc_info()``), a ``BaseException`` instance, a validated
    ``(type, exc, tb)`` triple, or ``None``/falsy (no exception).

    Returns the same attribute names :func:`record_exception_safe` emits on
    spans (``exception.type`` / ``exception.message`` / ``exception.stacktrace``)
    so both telemetry channels share one scrubbed shape, or ``None`` when
    *exc_info* resolves to nothing (structlog's behavior of leaving the event
    dict without an exception entry).
    """
    resolved = _resolve_exc_info(exc_info)
    if resolved is None:
        return None
    cls, exc, tb = resolved
    try:
        raw_stacktrace = _format_exception_traceback(cls, exc, tb)
    except BaseException:
        raw_stacktrace = "<exception traceback rendering failed>"
    return {
        "exception.type": _safe_type_attr(exc, "__qualname__"),
        "exception.message": ScrubbedText(sanitize_surrogates(safe_exception_message(exc))),
        "exception.stacktrace": ScrubbedText(sanitize_surrogates(_scrub_text(raw_stacktrace))),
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
#: terminal-write log's ``job_error_message``/``infra_error_message``,
#: dispatch's ``fail_error=…``, and the ``cause=…``/``reason=…`` diagnostics
#: whose sites interpolate ``str(exc)``/``repr(exc)``), not an automatically
#: exhaustive set: any new log field whose value carries rendered exception
#: text (``str(exc)``/``repr(exc)``/
#: ``traceback.format_exception``) must be registered here (or in
#: :data:`EXCEPTION_TRACEBACK_FIELDS` for tracebacks) or the log processor
#: will pass it through unredacted. Short classification strings
#: ("deadline_exceeded") pass the scrubbers unchanged, so registering an
#: exception-bearing field only modifies text that carries exception detail.
#: Call sites pass these fields UNSLICED: the processor masks first and bounds
#: second (``TASKQ_EXCEPTION_MESSAGE_MAX_CHARS``), and a call-site display cut
#: applied to the raw text can split a credential's framing -- a URI password
#: cut from its ``@host`` delimiter -- leaving the mask nothing to recognize.
EXCEPTION_MESSAGE_FIELDS = frozenset(
    {
        "detail",
        "error",
        "error_message",
        "exc",
        "job_error_message",
        "infra_error_message",
        "fail_error",
        "cause",
        "reason",
    }
)

#: Event-dict field names that conventionally carry rendered traceback text,
#: scrubbed line-wise like :func:`render_exception`, without the message-length
#: bound, so the traceback stays diagnostic. Same registration convention as
#: :data:`EXCEPTION_MESSAGE_FIELDS`.
EXCEPTION_TRACEBACK_FIELDS = frozenset(
    {"error_traceback", "job_error_traceback", "infra_error_traceback", "stderr_tail"}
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
