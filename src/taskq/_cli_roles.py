"""``taskq roles``: render, apply, and verify the TaskQ role baseline.

Three commands over the packaged baseline in :mod:`taskq.roles`:

* ``sql`` renders the self-contained apply or fail-closed verify script to
  stdout without opening a database connection, for ``psql -v ON_ERROR_STOP=1``
  and external deployment pipelines.
* ``apply`` establishes shared ownership, migration-identity membership, default
  privileges, and minimal runtime grants against the direct Postgres endpoint.
* ``verify`` runs the read-only catalog check and exits non-zero when any
  finding is returned, with a machine-readable ``--json`` document for CI.

Roles and schema identifiers are validated before any connection is opened, and
credential-provider and connection teardown is the shared scoped adapter from
:mod:`taskq._cli_common`.
"""

from __future__ import annotations

import asyncio
from typing import Annotated, Final, Literal, NoReturn, TypeAlias

import asyncpg
import typer

from taskq._cli_common import (
    PgCredentialProviderOption,
    cli_pg_connection,
    load_cli_settings,
)
from taskq._json import dumps_str
from taskq.obs._redact_exc import safe_exception_message, scrub_exception_field
from taskq.roles import (
    RoleBaselineConfig,
    RoleFinding,
    RoleVerificationReport,
    apply_role_baseline,
    render_role_baseline_sql,
    render_verify_baseline_sql,
    verify_role_baseline,
)
from taskq.settings import TaskQSettings

__all__ = ["roles_app"]

roles_app = typer.Typer(
    no_args_is_help=True,
    help="Render, apply, and verify the least-privilege TaskQ database role baseline.",
)

# Traditional TypeAlias form: typer's CliRunner does not accept PEP 695 aliases.
SqlMode: TypeAlias = Literal["apply", "verify"]  # noqa: UP040  # Why: typer evaluates CLI option annotations at decoration time.

_SchemaOption = Annotated[
    str | None,
    typer.Option(
        "--schema",
        help="TaskQ schema name. Defaults to TASKQ_SCHEMA_NAME, or taskq when unset.",
    ),
]
_OwnerRoleOption = Annotated[
    str,
    typer.Option("--owner-role", help="NOLOGIN shared owner role for the TaskQ schema."),
]
_MigrationRoleOption = Annotated[
    list[str],
    typer.Option("--migration-role", help="Migration identity role (repeatable)."),
]
_RuntimeRoleOption = Annotated[
    list[str],
    typer.Option("--runtime-role", help="Least-privilege runtime role (repeatable)."),
]
_ExcludeWorkflowsOption = Annotated[
    bool,
    typer.Option(
        "--exclude-workflows",
        help="Withhold wf_* table and sequence privileges when workflows are disabled.",
    ),
]
_ExcludeLeaderOption = Annotated[
    bool,
    typer.Option(
        "--exclude-leader",
        help="Withhold maintenance_leader privileges when the worker leader is disabled.",
    ),
]
_JsonOption = Annotated[
    bool,
    typer.Option("--json", help="Print one JSON verification document on stdout instead of text."),
]

_APPLY_CLOSE_LABEL: Final[str] = "roles-apply"
_VERIFY_CLOSE_LABEL: Final[str] = "roles-verify"


def _fail(message: str) -> NoReturn:
    """Print one clean refusal on stderr and exit 1."""
    typer.echo(message, err=True)
    raise typer.Exit(code=1)


def _safe_error(exc: Exception) -> str:
    """Scrubbed, credential-free text for a failed database operation.

    The baseline runs as one PL/pgSQL DO block, so the statement that hit a
    lock timeout, statement timeout, or deadlock exists only in asyncpg's
    ``CONTEXT`` field — ``str(exc)`` carries just the server message. The
    context is appended scrubbed and bounded through the shared redactor
    (credential masking, ``DETAIL:`` dropping, message bound), so the
    operator sees the blocked DDL without any secret or row payload.
    """
    message = safe_exception_message(exc) or type(exc).__name__
    if isinstance(exc, asyncpg.PostgresError) and exc.context:
        context = scrub_exception_field("error", exc.context)
        if isinstance(context, str) and context.strip() and context not in message:
            message = f"{message}\nCONTEXT: {context}"
    return message


def _baseline_config(
    *,
    schema: str,
    owner_role: str,
    migration_roles: list[str],
    runtime_roles: list[str],
    exclude_workflows: bool,
    exclude_leader: bool,
) -> RoleBaselineConfig:
    try:
        return RoleBaselineConfig(
            schema=schema,
            owner_role=owner_role,
            migration_roles=migration_roles,
            runtime_roles=runtime_roles,
            exclude_workflows=exclude_workflows,
            exclude_leader=exclude_leader,
        )
    except ValueError as exc:
        _fail(f"invalid role baseline configuration: {exc}")


def _resolve_sql_schema(schema: str | None) -> str:
    if schema is not None:
        return schema
    return load_cli_settings(TaskQSettings, field_names=("schema_name",)).schema_name


def _load_connection_settings(
    schema: str | None, pg_credential_provider: str | None
) -> TaskQSettings:
    overrides = None if schema is None else {"schema_name": schema}
    return load_cli_settings(
        TaskQSettings,
        pg_provider_ref=pg_credential_provider,
        overrides=overrides,
    )


async def _apply_baseline(
    settings: TaskQSettings,
    config: RoleBaselineConfig,
    pg_provider_ref: str | None,
) -> None:
    async with cli_pg_connection(
        settings,
        close_label=_APPLY_CLOSE_LABEL,
        pg_provider_ref=pg_provider_ref,
    ) as conn:
        await apply_role_baseline(conn, config)


async def _verify_baseline(
    settings: TaskQSettings,
    config: RoleBaselineConfig,
    pg_provider_ref: str | None,
) -> RoleVerificationReport:
    async with cli_pg_connection(
        settings,
        close_label=_VERIFY_CLOSE_LABEL,
        pg_provider_ref=pg_provider_ref,
    ) as conn:
        return await verify_role_baseline(conn, config)


def _finding_document(finding: RoleFinding) -> dict[str, object]:
    return {
        "code": finding.code,
        "message": finding.message,
        "role": finding.role,
        "object_name": finding.object_name,
        "privilege": finding.privilege,
    }


def _verify_document(
    config: RoleBaselineConfig, report: RoleVerificationReport
) -> dict[str, object]:
    return {
        "ok": report.ok,
        "schema": config.schema,
        "owner_role": config.owner_role,
        "migration_roles": list(config.migration_roles),
        "runtime_roles": list(config.runtime_roles),
        "exclude_workflows": config.exclude_workflows,
        "exclude_leader": config.exclude_leader,
        "findings": [_finding_document(finding) for finding in report.findings],
    }


def _emit_verify(
    config: RoleBaselineConfig,
    report: RoleVerificationReport,
    *,
    json_output: bool,
) -> None:
    if json_output:
        typer.echo(dumps_str(_verify_document(config, report)))
        return
    if report.ok:
        typer.echo(f"TaskQ role baseline verification passed for schema {config.schema}")
        return
    for finding in report.findings:
        typer.echo(finding.message, err=True)
    typer.echo(
        f"TaskQ role baseline verification failed with {len(report.findings)} finding(s) "
        f"for schema {config.schema}",
        err=True,
    )


@roles_app.command("sql")
def roles_sql(
    owner_role: _OwnerRoleOption,
    migration_role: _MigrationRoleOption,
    runtime_role: _RuntimeRoleOption,
    schema: _SchemaOption = None,
    exclude_workflows: _ExcludeWorkflowsOption = False,
    exclude_leader: _ExcludeLeaderOption = False,
    mode: Annotated[
        SqlMode,
        typer.Option(
            "--mode", help="Emit the idempotent apply script or fail-closed verify script."
        ),
    ] = "apply",
) -> None:
    """Render the self-contained role baseline SQL to stdout without connecting."""
    config = _baseline_config(
        schema=_resolve_sql_schema(schema),
        owner_role=owner_role,
        migration_roles=migration_role,
        runtime_roles=runtime_role,
        exclude_workflows=exclude_workflows,
        exclude_leader=exclude_leader,
    )
    if mode == "apply":
        sql = render_role_baseline_sql(config)
    else:
        sql = render_verify_baseline_sql(config)
    typer.echo(sql, nl=False)


@roles_app.command("apply")
def roles_apply(
    owner_role: _OwnerRoleOption,
    migration_role: _MigrationRoleOption,
    runtime_role: _RuntimeRoleOption,
    schema: _SchemaOption = None,
    exclude_workflows: _ExcludeWorkflowsOption = False,
    exclude_leader: _ExcludeLeaderOption = False,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Apply the idempotent least-privilege role baseline to Postgres."""
    config = _baseline_config(
        schema=_resolve_sql_schema(schema),
        owner_role=owner_role,
        migration_roles=migration_role,
        runtime_roles=runtime_role,
        exclude_workflows=exclude_workflows,
        exclude_leader=exclude_leader,
    )
    settings = _load_connection_settings(config.schema, pg_credential_provider)
    try:
        asyncio.run(_apply_baseline(settings, config, pg_credential_provider))
    except typer.Exit:
        raise
    except Exception as exc:
        _fail(f"taskq roles apply failed: {_safe_error(exc)}")
    typer.echo(
        f"applied TaskQ role baseline for schema {config.schema}: "
        f"owner {config.owner_role}, "
        f"{len(tuple(config.migration_roles))} migration role(s), "
        f"{len(tuple(config.runtime_roles))} runtime role(s)"
    )


@roles_app.command("verify")
def roles_verify(
    owner_role: _OwnerRoleOption,
    migration_role: _MigrationRoleOption,
    runtime_role: _RuntimeRoleOption,
    schema: _SchemaOption = None,
    exclude_workflows: _ExcludeWorkflowsOption = False,
    exclude_leader: _ExcludeLeaderOption = False,
    json_output: _JsonOption = False,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Verify the least-privilege role baseline and fail closed on any finding."""
    config = _baseline_config(
        schema=_resolve_sql_schema(schema),
        owner_role=owner_role,
        migration_roles=migration_role,
        runtime_roles=runtime_role,
        exclude_workflows=exclude_workflows,
        exclude_leader=exclude_leader,
    )
    settings = _load_connection_settings(config.schema, pg_credential_provider)
    try:
        report = asyncio.run(_verify_baseline(settings, config, pg_credential_provider))
    except typer.Exit:
        raise
    except Exception as exc:
        _fail(f"taskq roles verify failed: {_safe_error(exc)}")
    _emit_verify(config, report, json_output=json_output)
    if not report.ok:
        raise typer.Exit(code=1)
