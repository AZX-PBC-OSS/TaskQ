"""The ``taskq doctor`` report renderer.

Formatting only: the stored-capacity table, the confirmations of checks that
came back green, and the findings. Every judgement behind a line is the
engine's (:mod:`taskq.doctor.engine`); this module decides where the line
prints.
"""

from __future__ import annotations

import typer

from taskq.actor_config_ops import ActorConfigRow
from taskq.doctor.engine import DoctorContext, DoctorReport


def describe_actor_capacity(row: ActorConfigRow) -> str:
    """One actor's stored capacity, with every special value named.

    A bare ``0`` and a bare blank are the two values an operator most
    often misreads: zero looks like a broken row rather than the drain it
    is, and NULL looks like half-written data rather than the "no
    actor-level cap" it actually configures. Both get a word.
    """
    if row.max_concurrent is None:
        concurrent = "uncapped (stored NULL, no actor-level cap)"
    elif row.max_concurrent == 0:
        concurrent = "0, DRAIN MODE (deliberately stopped; jobs enqueue and never run)"
    else:
        concurrent = str(row.max_concurrent)
    pending = "unlimited (stored NULL)" if row.max_pending is None else str(row.max_pending)
    return f"max_concurrent={concurrent}  max_pending={pending}"


def render_report(ctx: DoctorContext, report: DoctorReport) -> None:
    """Print one report: the stored capacity, the green checks, the findings."""
    typer.echo("stored actor capacity:")
    for row in sorted(ctx.reads.actor_rows, key=lambda r: r.actor):
        typer.echo(f"  {row.actor:<20} queue={row.queue:<16} {describe_actor_capacity(row)}")
    if not ctx.reads.actor_rows:
        typer.echo("  (no stored actor_config rows)")

    for confirmation in report.confirmations:
        typer.echo(confirmation)

    typer.echo("")
    typer.echo(f"findings ({len(report.findings)}):")
    for finding in report.findings:
        typer.echo(f"  - {finding}")
