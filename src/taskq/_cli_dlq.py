"""``taskq dlq``: the operator surface over the formal dead-letter queue.

Four questions, one noun: what is open (``list``), what happened to this
episode (``show``), put it back on the queue (``redrive``), or close it for
good (``discard``).

The domain vocabulary is not re-derived here. Statuses, refusal
classification, the cursor codec, and the ``max_attempts``/``time_budget``
bounds all come from :mod:`taskq.dlq` (and the ``Backend`` methods the
client delegates to), so the CLI cannot drift from the backend about what
a refusal is. This module turns argv into those types, renders the result,
and maps a non-actionable outcome onto a non-zero exit code.

Two rules hold every command:

* **Validate everything before the first round trip.** Enum flags, UUIDs,
  cursors, limits, and durations are narrowed at the door, so a mistyped
  command costs a usage error rather than a pool, a lock, or a mutation.
* **A refusal is a failure.** Every status but a completed (or previewed)
  redrive exits 1 and says why on stderr, so a script can never read a
  refusal as success.
"""

from __future__ import annotations

import asyncio
import dataclasses
import shlex
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Annotated, Any, Final, NoReturn
from uuid import UUID

import typer

from taskq._cli_common import (
    PgCredentialProviderOption,
    cli_client,
    cli_principal,
    duration_flag,
    format_max_attempts,
    load_cli_settings,
    resolve_provider_ref,
)
from taskq._json import dumps_str
from taskq._text import (
    PG_CREDENTIAL_PROVIDER_FLAG,
    append_shell_option,
    bounded_line,
)
from taskq.backend._protocol import JobId, JobRow
from taskq.dlq import (
    DEAD_LETTER_OWNER_KINDS,
    DEAD_LETTER_REASONS,
    DeadLetterEntry,
    DeadLetterFilter,
    RedriveBatchResult,
    RedriveOutcome,
    decode_dead_letter_cursor,
    parse_dead_letter_owner_kind,
    parse_dead_letter_reason,
    validate_redrive_arguments,
    workflow_retry_command,
)
from taskq.settings import TaskQSettings

__all__ = ["dlq_app"]

dlq_app = typer.Typer(
    no_args_is_help=True,
    help="Inspect and operate on dead-letter episodes (list, show, redrive, discard).",
)

#: Upper bound on one page or one bulk run. The CLI is an interactive
#: surface: a deeper backlog is traversed with ``--cursor`` (list) or by
#: re-running (redrive/discard), so a single command never buffers an
#: unbounded result or prints an unbounded report.
_MAX_LIMIT: Final = 1000
_DEFAULT_PAGE_LIMIT: Final = 50
_DEFAULT_BULK_LIMIT: Final = 100
#: Caps for DB-sourced text on the ``dlq`` text surfaces: a class name is
#: an identifier (the ``taskq job show`` bound), an error or close reason is
#: free text (the timeline bound). One printable line each, so a legacy or
#: hand-edited row cannot move the operator's terminal around.
_ERROR_CLASS_LINE_LIMIT: Final = 60
_ERROR_TEXT_LINE_LIMIT: Final = 120

# ── options ────────────────────────────────────────────────────────────
#
# ``Annotated`` aliases keep the flag surface — names and help — declared
# once for the four commands that share it. Everything that has to agree about
# a filter reads :data:`_FILTER_FLAGS` below; only the Typer signatures of
# ``dlq_list``/``dlq_redrive``/``dlq_discard`` restate the option names.


def _one_of(values: frozenset[str]) -> str:
    return ", ".join(sorted(values))


_ActorOption = Annotated[str | None, typer.Option("--actor", help="Only episodes for this actor.")]
_QueueOption = Annotated[
    str | None, typer.Option("--queue", help="Only episodes whose source ran on this queue.")
]
_ErrorClassOption = Annotated[
    str | None,
    typer.Option("--error-class", help="Only episodes whose source failed with this class."),
]
_ReasonOption = Annotated[
    str | None,
    typer.Option(
        "--reason",
        help=f"Only episodes with this dead-letter reason ({_one_of(DEAD_LETTER_REASONS)}).",
    ),
]
_OwnerKindOption = Annotated[
    str | None,
    typer.Option(
        "--owner-kind",
        help=f"Only episodes owned by this kind ({_one_of(DEAD_LETTER_OWNER_KINDS)}).",
    ),
]
_AllOption = Annotated[
    bool,
    typer.Option("--all", help="Target every open episode (bounded by --limit)."),
]
_LimitOption = Annotated[
    int | None,
    typer.Option(
        "--limit",
        help=f"Bulk bound: how many open episodes to examine (1-{_MAX_LIMIT}; default "
        f"{_DEFAULT_BULK_LIMIT}). Bulk targets only.",
    ),
]
_DryRunOption = Annotated[
    bool, typer.Option("--dry-run", help="Report what would happen; write nothing.")
]
_JsonOption = Annotated[
    bool, typer.Option("--json", help="Print one JSON document on stdout instead of text.")
]

# ── input narrowing ────────────────────────────────────────────────────


def _fail(message: str) -> NoReturn:
    """The one usage-error shape: reason on stderr, exit 1."""
    typer.echo(message, err=True)
    raise typer.Exit(code=1)


@dataclass(frozen=True, slots=True)
class _FilterFlag:
    """One filter's CLI surface: its option, the predicate field it fills, its parser.

    ``parse`` is ``None`` for a free-text filter (the value is passed through
    as the operator typed it) and the domain parser for a closed vocabulary,
    so a mistyped ``--reason`` names the flag and the accepted set.
    """

    param: str
    field: str
    flag: str
    parse: Callable[[str], Any] | None = None

    def narrow(self, raw: str | None) -> Any:
        """The narrowed predicate value, or ``None`` when the flag was omitted."""
        if raw is None or self.parse is None:
            return raw
        try:
            return self.parse(raw)
        except ValueError as exc:
            _fail(f"{self.flag}: {exc}")


#: Every filter flag, in the order the commands document them. Filter parsing,
#: the supplied-flag check, the next-page hint, and the no-target error all
#: read this one table, so a new filter is one row here plus the option
#: parameter in the three command signatures.
_FILTER_FLAGS: Final[tuple[_FilterFlag, ...]] = (
    _FilterFlag("actor", "actor", "--actor"),
    _FilterFlag("queue", "queue", "--queue"),
    _FilterFlag("error_class", "error_class", "--error-class"),
    _FilterFlag("reason", "dlq_reason", "--reason", parse_dead_letter_reason),
    _FilterFlag("owner_kind", "owner_kind", "--owner-kind", parse_dead_letter_owner_kind),
)

_FILTER_TARGET_HINT: Final[str] = ", ".join(spec.flag for spec in _FILTER_FLAGS)


def _supplied_filters(
    *,
    actor: str | None,
    queue: str | None,
    error_class: str | None,
    reason: str | None,
    owner_kind: str | None,
) -> dict[str, str | None]:
    """The raw option values a command declares, keyed by option parameter.

    The one place the option aliases' parameter names are restated, so
    :data:`_FILTER_FLAGS` can map a parameter to its predicate field without
    either of them knowing the other's vocabulary.
    """
    return {
        "actor": actor,
        "queue": queue,
        "error_class": error_class,
        "reason": reason,
        "owner_kind": owner_kind,
    }


def _dead_letter_filter(supplied: Mapping[str, str | None]) -> DeadLetterFilter:
    """Build the filter every command's flags describe."""
    return DeadLetterFilter(
        **{spec.field: spec.narrow(supplied.get(spec.param)) for spec in _FILTER_FLAGS}
    )


def _supplied_filter_flags(supplied: Mapping[str, str | None]) -> list[str]:
    """The filter flags the operator actually supplied, by flag name."""
    return [spec.flag for spec in _FILTER_FLAGS if supplied.get(spec.param) is not None]


def _bounded_limit(limit: int) -> int:
    if not 1 <= limit <= _MAX_LIMIT:
        _fail(f"--limit must be between 1 and {_MAX_LIMIT}, got {limit}")
    return limit


def _dead_letter_id(text: str) -> UUID:
    try:
        return UUID(text)
    except ValueError:
        _fail(f"invalid dead-letter id (expected a UUID): {text!r}")


def _request_id(text: str | None) -> UUID | None:
    if text is None:
        return None
    try:
        return UUID(text)
    except ValueError:
        _fail(f"invalid --request-id (expected a UUID): {text!r}")


def _cursor(text: str | None) -> str | None:
    """Reject a cursor no page could have issued before opening a connection."""
    if text is None:
        return None
    try:
        decode_dead_letter_cursor(text)
    except ValueError:
        _fail(f"invalid --cursor (expected a token from a previous `taskq dlq list`): {text!r}")
    return text


def _redrive_bounds(max_attempts: int | None, time_budget: timedelta | None) -> None:
    """Apply the bounds both backends enforce before any connection exists."""
    try:
        validate_redrive_arguments(max_attempts=max_attempts, time_budget=time_budget)
    except ValueError as exc:
        _fail(str(exc))


def _supplied_flags(*flags: tuple[str, bool]) -> list[str]:
    """The bulk-targeting flags the operator actually supplied, by flag name."""
    return [flag for flag, supplied in flags if supplied]


# ── output ─────────────────────────────────────────────────────────────


def _echo_json(document: Mapping[str, object]) -> None:
    typer.echo(dumps_str(document))


def _entry_document(entry: DeadLetterEntry) -> dict[str, object]:
    """One episode as JSON, field for field from the carrier itself."""
    return dataclasses.asdict(entry)


def _source_summary(row: JobRow) -> dict[str, object]:
    """The source-job fields an operator diagnoses an episode with.

    The full row belongs to ``taskq job show``; this is the JSON summary
    of the source facts an operator uses to diagnose an episode.
    """
    return {
        "job_id": row.id,
        "archived": row.archived,
        "actor": row.actor,
        "queue": row.queue,
        "status": row.status,
        "attempt": row.attempt,
        "max_attempts": row.max_attempts,
        "retry_kind": row.retry_kind,
        "error_class": row.error_class,
        "error_message": row.error_message,
        "finished_at": row.finished_at,
    }


def _blocking(outcome: RedriveOutcome) -> bool:
    """Whether this outcome must fail the command.

    A completed redrive and the dry-run preview are the only outcomes that
    did (or would do) what the operator asked; everything else — refusal,
    missing episode, unreadable source — leaves the queue unchanged.
    """
    return outcome.is_refusal


def _outcome_line(outcome: RedriveOutcome, pg_provider_ref: str | None = None) -> str:
    cells = [str(outcome.dead_letter_id), outcome.status]
    if outcome.redriven_job_id is not None:
        cells.append(f"redriven_job_id {outcome.redriven_job_id}")
    command = _workflow_retry_hint(outcome.flow_id, outcome.step_key, pg_provider_ref)
    if command is not None:
        cells.append(f"next: {command}")
    elif outcome.step_key is not None:
        cells.append(f"step {outcome.step_key}")
    return "  ".join(cells)


def _workflow_retry_hint(
    flow_id: str | None, step_key: str | None, pg_provider_ref: str | None = None
) -> str | None:
    """The copy-pastable workflow-retry remedy, carrying the active provider.

    The command shape stays the CLI-agnostic
    :func:`taskq.dlq.workflow_retry_command`; this appends the command's
    effective ``--pg-credential-provider`` so the retried workflow resolves
    the same credential path the redrive did, instead of whatever the
    operator's next shell happens to select.
    """
    command = workflow_retry_command(flow_id, step_key)
    if command is None:
        return None
    return append_shell_option(command, PG_CREDENTIAL_PROVIDER_FLAG, pg_provider_ref)


def _redrive_document(outcomes: Sequence[RedriveOutcome], *, dry_run: bool) -> dict[str, object]:
    rows: list[dict[str, object]] = []
    for outcome in outcomes:
        row: dict[str, object] = dataclasses.asdict(outcome)
        row["retry_command"] = workflow_retry_command(outcome.flow_id, outcome.step_key)
        rows.append(row)
    return {"dry_run": dry_run, "outcomes": rows}


def _blocked_line(
    blocked: Sequence[RedriveOutcome],
    *,
    examined: int,
    dry_run: bool,
    pg_provider_ref: str | None = None,
) -> str:
    """The one stderr line a blocked run ends with, naming every remedy."""
    counts = Counter(outcome.status for outcome in blocked)
    detail = ", ".join(f"{status} {count}" for status, count in sorted(counts.items()))
    verb = "would be refused" if dry_run else "refused"
    line = f"{verb}: {detail} ({len(blocked)} of {examined} examined)"
    remedies = sorted(
        {
            command
            for command in (
                _workflow_retry_hint(outcome.flow_id, outcome.step_key, pg_provider_ref)
                for outcome in blocked
            )
            if command is not None
        }
    )
    if remedies:
        line += "; workflow-owned entries are retried with: " + "; ".join(remedies)
    return line


def _entry_line(entry: DeadLetterEntry) -> str:
    """One episode as a line of columns (id, reason, owner, actor/queue, error, state, age).

    Everything here is a closed-vocabulary token or an identifier except
    ``error_class``, which is a free-text column and goes through the same
    one-printable-line rule as ``dlq show``.
    """
    cells = (
        str(entry.dead_letter_id),
        entry.dlq_reason,
        entry.owner_kind,
        f"{entry.actor}/{entry.queue}",
        bounded_line(entry.error_class, _ERROR_CLASS_LINE_LIMIT) or "-",
        entry.state,
        entry.entered_at.isoformat(),
    )
    return "  ".join(cells)


def _next_page_command(
    filters: DeadLetterFilter,
    *,
    limit: int,
    cursor: str,
    pg_provider_ref: str | None = None,
) -> str:
    """The copy-pastable next-page command, carrying this page's filters and auth.

    A cursor is only meaningful against the filter set that produced it, so
    the hint repeats the flags instead of leaving the operator to re-derive
    them. The selected provider ref must survive too: the next invocation
    otherwise falls back to whatever the environment happens to select. The
    cursor itself carries ``|``, which the shell would read as a pipe, hence
    the quoting.
    """
    parts = ["taskq", "dlq", "list"]
    for spec in _FILTER_FLAGS:
        value = getattr(filters, spec.field)
        if value is not None:
            parts.extend((spec.flag, shlex.quote(str(value))))
    if pg_provider_ref is not None:
        parts.extend((PG_CREDENTIAL_PROVIDER_FLAG, shlex.quote(pg_provider_ref)))
    parts.extend(("--limit", str(limit), "--cursor", shlex.quote(cursor)))
    return " ".join(parts)


# ── list ───────────────────────────────────────────────────────────────


@dlq_app.command("list")
def dlq_list(
    actor: _ActorOption = None,
    queue: _QueueOption = None,
    error_class: _ErrorClassOption = None,
    reason: _ReasonOption = None,
    owner_kind: _OwnerKindOption = None,
    limit: Annotated[
        int,
        typer.Option("--limit", help=f"Page size (1-{_MAX_LIMIT})."),
    ] = _DEFAULT_PAGE_LIMIT,
    cursor: Annotated[
        str | None,
        typer.Option("--cursor", help="The next-page token from a previous `taskq dlq list`."),
    ] = None,
    json_output: _JsonOption = False,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """List open dead-letter episodes, newest first."""
    supplied = _supplied_filters(
        actor=actor, queue=queue, error_class=error_class, reason=reason, owner_kind=owner_kind
    )
    filters = _dead_letter_filter(supplied)
    page_limit = _bounded_limit(limit)
    page_cursor = _cursor(cursor)
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(
        _list(
            settings,
            filters,
            limit=page_limit,
            cursor=page_cursor,
            json_output=json_output,
            pg_provider_ref=pg_credential_provider,
        )
    )


async def _list(
    settings: TaskQSettings,
    filters: DeadLetterFilter,
    *,
    limit: int,
    cursor: str | None,
    json_output: bool,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_client(settings, pg_provider_ref=pg_provider_ref) as tq:
        page = await tq.list_dead_letters(filters, limit=limit, cursor=cursor)
    if json_output:
        _echo_json(
            {
                "entries": [_entry_document(entry) for entry in page.entries],
                "next_cursor": page.next_cursor,
            }
        )
        return
    if not page.entries:
        typer.echo("no open dead letters match")
    for entry in page.entries:
        typer.echo(_entry_line(entry))
    if page.next_cursor is not None:
        next_command = _next_page_command(
            filters,
            limit=limit,
            cursor=page.next_cursor,
            pg_provider_ref=resolve_provider_ref(pg_provider_ref, settings.pg_credential_provider),
        )
        typer.echo(f"next page: {next_command}")


# ── show ───────────────────────────────────────────────────────────────


@dlq_app.command("show")
def dlq_show(
    dead_letter_id: Annotated[str, typer.Argument(help="Dead-letter id (UUID).")],
    json_output: _JsonOption = False,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Show one dead-letter episode and its source job, open or closed."""
    parsed = _dead_letter_id(dead_letter_id)
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(
        _show(
            settings,
            parsed,
            json_output=json_output,
            pg_provider_ref=pg_credential_provider,
        )
    )


async def _show(
    settings: TaskQSettings,
    dead_letter_id: UUID,
    *,
    json_output: bool,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_client(settings, pg_provider_ref=pg_provider_ref) as tq:
        entry = await tq.get_dead_letter(dead_letter_id)
        if entry is None:
            _fail(f"no dead letter {dead_letter_id} in {settings.schema_name}")
        # get_row falls back to jobs_archive, so a pruned source still reads
        # here when the archive tier kept it; None means both tiers are gone.
        row = await tq.get_row(JobId(entry.source_job_id))
    if json_output:
        _echo_json(
            {
                "entry": _entry_document(entry),
                "source": None if row is None else _source_summary(row),
            }
        )
        return
    _render_entry(entry, resolve_provider_ref(pg_provider_ref, settings.pg_credential_provider))
    _render_source(row)


def _render_entry(entry: DeadLetterEntry, pg_provider_ref: str | None = None) -> None:
    typer.echo(f"dead_letter_id: {entry.dead_letter_id}")
    typer.echo(f"state: {entry.state}")
    typer.echo(f"dlq_reason: {entry.dlq_reason}")
    typer.echo(f"owner_kind: {entry.owner_kind}")
    typer.echo(f"actor: {entry.actor}")
    typer.echo(f"queue: {entry.queue}")
    typer.echo(
        f"error_class: {bounded_line(entry.error_class, _ERROR_CLASS_LINE_LIMIT) or '(none)'}"
    )
    typer.echo(f"original_status: {entry.original_status}")
    typer.echo(f"source_job_id: {entry.source_job_id}")
    typer.echo(f"source_attempt: {entry.source_attempt}")
    typer.echo(f"source_finished_at: {entry.source_finished_at or '(none)'}")
    typer.echo(f"entered_at: {entry.entered_at}")
    typer.echo(f"has_batch_id: {'yes' if entry.has_batch_id else 'no'}")
    typer.echo(f"flow_id: {entry.flow_id or '(none)'}")
    typer.echo(f"step_key: {entry.step_key or '(none)'}")
    workflow_retry = _workflow_retry_hint(entry.flow_id, entry.step_key, pg_provider_ref)
    if workflow_retry is not None:
        typer.echo(f"workflow_retry: {workflow_retry}")
    typer.echo(f"request_id: {entry.request_id or '(none)'}")
    typer.echo(f"redriven_job_id: {entry.redriven_job_id or '(none)'}")
    typer.echo(f"closed_at: {entry.closed_at or '(none)'}")
    typer.echo(f"closed_by: {entry.closed_by or '(none)'}")
    typer.echo(
        f"close_reason: {bounded_line(entry.close_reason, _ERROR_TEXT_LINE_LIMIT) or '(none)'}"
    )


def _render_source(row: JobRow | None) -> None:
    """The source row's fate, named on its own line so an absence is visible."""
    if row is None:
        typer.echo(
            "source: unavailable (source_unavailable — purged from both jobs and jobs_archive)"
        )
        return
    typer.echo(f"source: {'jobs_archive (archived)' if row.archived else 'jobs'}")
    typer.echo(f"job_status: {row.status}")
    typer.echo(
        f"job_attempt: {row.attempt}/{format_max_attempts(row.max_attempts, row.retry_kind)}"
    )
    typer.echo(
        f"job_error_class: {bounded_line(row.error_class, _ERROR_CLASS_LINE_LIMIT) or '(none)'}"
    )
    typer.echo(
        f"job_error_message: {bounded_line(row.error_message, _ERROR_TEXT_LINE_LIMIT) or '(none)'}"
    )
    typer.echo(f"job_finished_at: {row.finished_at or '(none)'}")


# ── redrive ────────────────────────────────────────────────────────────


@dlq_app.command("redrive")
def dlq_redrive(
    dead_letter_id: Annotated[
        str | None,
        typer.Argument(help="One dead-letter id (UUID). Omit to redrive by filter or --all."),
    ] = None,
    actor: _ActorOption = None,
    queue: _QueueOption = None,
    error_class: _ErrorClassOption = None,
    reason: _ReasonOption = None,
    owner_kind: _OwnerKindOption = None,
    all_: _AllOption = False,
    limit: _LimitOption = None,
    max_attempts: Annotated[
        int | None,
        typer.Option(
            "--max-attempts", help="Attempt ceiling for the redriven clone (default: unchanged)."
        ),
    ] = None,
    time_budget: Annotated[
        str | None,
        typer.Option(
            "--time-budget",
            help="New schedule_to_close budget for the clone (e.g. 45, 30m, 2h, 7d).",
        ),
    ] = None,
    request_id: Annotated[
        str | None,
        typer.Option(
            "--request-id",
            help="Your idempotency token for this redrive (replay it to get the same answer for "
            "one entry; on a bulk run it is recorded as audit provenance).",
        ),
    ] = None,
    dry_run: _DryRunOption = False,
    json_output: _JsonOption = False,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Redrive one dead letter, or every open one matching the filters.

    Workflow nodes, batch members, and indefinite-retry rows whose deadline
    has elapsed are refused rather than cloned: each has an owner of its
    own, and the refusal names it. Any refusal exits non-zero. A completed
    redrive leaves the source terminal and unretryable while its episode
    remains `redriven`: `taskq job retry` on that source exits non-zero,
    because the clone is the re-run.
    """
    supplied = _supplied_filters(
        actor=actor, queue=queue, error_class=error_class, reason=reason, owner_kind=owner_kind
    )
    filters = _dead_letter_filter(supplied)
    parsed_id = None if dead_letter_id is None else _dead_letter_id(dead_letter_id)
    budget = None if time_budget is None else duration_flag(time_budget, flag="--time-budget")
    parsed_request = _request_id(request_id)
    _redrive_bounds(max_attempts, budget)

    bulk_flags = _supplied_filter_flags(supplied) + _supplied_flags(
        ("--all", all_),
        ("--limit", limit is not None),
        ("--dry-run", dry_run),
    )
    if parsed_id is not None:
        if bulk_flags:
            _fail(
                f"{', '.join(bulk_flags)} target a bulk redrive; one dead letter is redriven "
                "directly, so drop them (or drop the id to redrive a filtered set)"
            )
        settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
        asyncio.run(
            _redrive_one(
                settings,
                parsed_id,
                request_id=parsed_request,
                max_attempts=max_attempts,
                time_budget=budget,
                json_output=json_output,
                pg_provider_ref=pg_credential_provider,
            )
        )
        return
    if not all_ and not filters.has_predicates():
        _fail(
            "redrive needs a target: one dead-letter id, at least one filter "
            f"({_FILTER_TARGET_HINT}), or --all"
        )
    bulk_limit = _bounded_limit(limit if limit is not None else _DEFAULT_BULK_LIMIT)
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(
        _redrive_bulk(
            settings,
            filters,
            limit=bulk_limit,
            request_id=parsed_request,
            max_attempts=max_attempts,
            time_budget=budget,
            dry_run=dry_run,
            json_output=json_output,
            pg_provider_ref=pg_credential_provider,
        )
    )


async def _redrive_one(
    settings: TaskQSettings,
    dead_letter_id: UUID,
    *,
    request_id: UUID | None,
    max_attempts: int | None,
    time_budget: timedelta | None,
    json_output: bool,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_client(settings, pg_provider_ref=pg_provider_ref) as tq:
        outcome = await tq.redrive_dead_letter(
            dead_letter_id,
            request_id=request_id,
            actor_by=cli_principal(),
            max_attempts=max_attempts,
            time_budget=time_budget,
        )
    effective_ref = resolve_provider_ref(pg_provider_ref, settings.pg_credential_provider)
    if json_output:
        _echo_json(_redrive_document([outcome], dry_run=False))
    else:
        typer.echo(_outcome_line(outcome, effective_ref))
    if _blocking(outcome):
        typer.echo(
            _blocked_line([outcome], examined=1, dry_run=False, pg_provider_ref=effective_ref),
            err=True,
        )
        raise typer.Exit(code=1)


async def _redrive_bulk(
    settings: TaskQSettings,
    filters: DeadLetterFilter,
    *,
    limit: int,
    request_id: UUID | None,
    max_attempts: int | None,
    time_budget: timedelta | None,
    dry_run: bool,
    json_output: bool,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_client(settings, pg_provider_ref=pg_provider_ref) as tq:
        result = await tq.redrive_dead_letters(
            filters,
            limit=limit,
            request_id=request_id,
            actor_by=cli_principal(),
            max_attempts=max_attempts,
            time_budget=time_budget,
            dry_run=dry_run,
        )
    _report_bulk_redrive(
        result,
        json_output=json_output,
        pg_provider_ref=resolve_provider_ref(pg_provider_ref, settings.pg_credential_provider),
    )


def _report_bulk_redrive(
    result: RedriveBatchResult, *, json_output: bool, pg_provider_ref: str | None = None
) -> None:
    if json_output:
        _echo_json(_redrive_document(result.outcomes, dry_run=result.dry_run))
    elif not result.outcomes:
        typer.echo("no open dead letters match")
    else:
        for outcome in result.outcomes:
            typer.echo(_outcome_line(outcome, pg_provider_ref))
        completed = sum(1 for outcome in result.outcomes if outcome.ok)
        previewed = sum(1 for outcome in result.outcomes if outcome.is_preview)
        refused = sum(1 for outcome in result.outcomes if outcome.is_refusal)
        label = "would redrive" if result.dry_run else "redriven"
        typer.echo(
            f"examined: {len(result.outcomes)}  {label}: {completed + previewed}  "
            f"refused: {refused}"
        )
    blocked = [outcome for outcome in result.outcomes if _blocking(outcome)]
    if blocked:
        typer.echo(
            _blocked_line(
                blocked,
                examined=len(result.outcomes),
                dry_run=result.dry_run,
                pg_provider_ref=pg_provider_ref,
            ),
            err=True,
        )
        raise typer.Exit(code=1)


# ── discard ────────────────────────────────────────────────────────────


@dlq_app.command("discard")
def dlq_discard(
    dead_letter_ids: Annotated[
        list[str] | None,
        typer.Argument(help="Dead-letter ids (UUIDs). Omit to discard by filter or --all."),
    ] = None,
    actor: _ActorOption = None,
    queue: _QueueOption = None,
    error_class: _ErrorClassOption = None,
    reason: _ReasonOption = None,
    owner_kind: _OwnerKindOption = None,
    all_: _AllOption = False,
    reason_text: Annotated[
        str | None,
        typer.Option(
            "--reason-text",
            help="Why these episodes are being closed (required; recorded on every entry).",
        ),
    ] = None,
    limit: _LimitOption = None,
    dry_run: _DryRunOption = False,
    json_output: _JsonOption = False,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Close dead letters without redriving them.

    The escape hatch for episodes that can never be redriven: the source was
    purged from both tiers, the data is poison, or the work is obsolete.
    """
    reason_record = _reason_text(reason_text)
    supplied = _supplied_filters(
        actor=actor, queue=queue, error_class=error_class, reason=reason, owner_kind=owner_kind
    )
    filters = _dead_letter_filter(supplied)
    ids = tuple(_dead_letter_id(value) for value in dead_letter_ids or ())

    bulk_flags = _supplied_filter_flags(supplied) + _supplied_flags(
        ("--all", all_),
        ("--limit", limit is not None),
    )
    if ids and bulk_flags:
        _fail(
            f"{', '.join(bulk_flags)} target a bulk discard; explicit ids are discarded on "
            "their own, so drop them (or drop the ids to discard a filtered set)"
        )
    if not ids and not all_ and not filters.has_predicates():
        _fail(
            "discard needs a target: at least one dead-letter id, a filter "
            f"({_FILTER_TARGET_HINT}), or --all"
        )

    if ids:
        # Every named id is a target, so the bound is the target set itself:
        # the backend's default limit would silently close only the first 100.
        settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
        asyncio.run(
            _discard_ids(
                settings,
                ids,
                reason=reason_record,
                dry_run=dry_run,
                json_output=json_output,
                pg_provider_ref=pg_credential_provider,
            )
        )
        return
    bulk_limit = _bounded_limit(limit if limit is not None else _DEFAULT_BULK_LIMIT)
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(
        _discard_bulk(
            settings,
            filters,
            reason=reason_record,
            limit=bulk_limit,
            dry_run=dry_run,
            json_output=json_output,
            pg_provider_ref=pg_credential_provider,
        )
    )


def _reason_text(text: str | None) -> str:
    """The required operator reason, non-empty after trimming."""
    reason = (text or "").strip()
    if not reason:
        _fail(
            "discard requires --reason-text: the reason is recorded on every closed entry "
            "and an empty one makes the closure unattributable"
        )
    return reason


async def _discard_ids(
    settings: TaskQSettings,
    ids: Sequence[UUID],
    *,
    reason: str,
    dry_run: bool,
    json_output: bool,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_client(settings, pg_provider_ref=pg_provider_ref) as tq:
        result = await tq.discard_dead_letters(
            ids,
            reason=reason,
            actor_by=cli_principal(),
            limit=len(ids),
            dry_run=dry_run,
        )
    _echo_discard(result.dead_letter_ids, dry_run=dry_run, json_output=json_output)
    # A named id the write did not close is reported, never dropped: the
    # operator asked for that exact episode.
    discarded_ids = set(result.dead_letter_ids)
    missed = [dead_letter_id for dead_letter_id in ids if dead_letter_id not in discarded_ids]
    if missed:
        _fail(
            f"not discarded (already closed, or no such episode): "
            f"{', '.join(str(dead_letter_id) for dead_letter_id in missed)}"
        )


async def _discard_bulk(
    settings: TaskQSettings,
    filters: DeadLetterFilter,
    *,
    reason: str,
    limit: int,
    dry_run: bool,
    json_output: bool,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_client(settings, pg_provider_ref=pg_provider_ref) as tq:
        result = await tq.discard_dead_letters(
            filters,
            reason=reason,
            actor_by=cli_principal(),
            limit=limit,
            dry_run=dry_run,
        )
    if json_output or result.dead_letter_ids:
        _echo_discard(result.dead_letter_ids, dry_run=dry_run, json_output=json_output)
    else:
        # A filter that matched nothing is an answer, not a failure: say so
        # rather than printing an empty result the operator has to interpret.
        typer.echo("no open dead letters match")


def _echo_discard(dead_letter_ids: Sequence[UUID], *, dry_run: bool, json_output: bool) -> None:
    """Render one discard result: the JSON document, or the closed ids."""
    if json_output:
        _echo_json({"dry_run": dry_run, "dead_letter_ids": list(dead_letter_ids)})
        return
    if dry_run:
        typer.echo(f"dry run (nothing written): {len(dead_letter_ids)} entry(s) would be discarded")
    else:
        typer.echo(f"discarded: {len(dead_letter_ids)}")
    for dead_letter_id in dead_letter_ids:
        typer.echo(f"  {dead_letter_id}")
