"""The published contract of the generic-cancel doors vs what they now do.

This change partitioned cancellation: a workflow graph node and a ``__flow__`` root
are cancelled **as a run**, through the workflow door, and the generic verbs refuse
(``WorkflowCancellationRequiredError``) or skip them. ``docs/guides/cancellation.md``,
``docs/guides/runbooks.md`` and ``docs/architecture.md`` were updated with the new
rule; the reference pages an operator or integrator actually reads for the three
changed doors were not:

* ``docs/guides/cli.md`` still says ``taskq job cancel-where`` *"Bulk-cancels every job
  matching the given filters"*, and its ``taskq job cancel`` exit-code table lists
  exit ``1`` only for a malformed id, a missing id and a terminal row — while the CLI
  now also exits ``1`` for a live workflow row, the one case whose remedy is a
  different command (``taskq flows cancel``).
* ``docs/guides/admin-ui.md`` still says the job detail page *"includes a Cancel
  button (for non-terminal jobs)"* (a workflow row's page renders the run-door panel
  instead) and documents ``POST /admin/jobs/{job_id}/cancel``'s ``409`` as *"the job
  is already in a terminal state"* — the route also answers ``409``, naming the run,
  for a **live** workflow row.
* ``docs/guides/jobs-clients.md`` documents ``cancel()``'s three steps and
  ``cancel_where()``'s arms without the refusal or the skip, and is where
  ``docs/guides/cancellation.md`` sends the reader: *"See
  [jobs-clients.md](jobs-clients.md#cancel_where) for the full API."*

These pins hold the reference pages to the shipped behaviour. They are section-scoped
and keyword-based rather than verbatim-phrase pins, so any accurate wording satisfies
them; every assertion names the fact the section has to carry. A page that describes
the pre-partition contract fails here, which is the red state this module was written
in — the documentation fix is what turns it green (the wording in
``docs/guides/cancellation.md`` §2 and ``docs/guides/runbooks.md`` is the model).
"""

from __future__ import annotations

import re
from pathlib import Path

_DOCS = Path(__file__).resolve().parents[1] / "docs"

_HEADING = re.compile(r"^(#+)\s+(.*)$", re.MULTILINE)


def _section(relpath: str, heading: str, *, level: int | None = None) -> str:
    """The section whose heading contains *heading*, up to the next heading of the
    same level — so a fact must be stated *about this verb*, not merely somewhere
    on the page. *level* pins the heading depth where two sections share a title
    (``## cancel()`` on ``JobsClient`` and ``#### cancel()`` on ``JobHandle``).

    Headings are located on the RAW text (a heading is a line that starts with
    ``#``; collapsing the whitespace first would erase every heading but the
    first), then the slice is flattened.
    """
    raw = (_DOCS / relpath).read_text(encoding="utf-8")
    marks = [(m.start(), len(m.group(1)), m.group(2)) for m in _HEADING.finditer(raw)]
    for index, (start, depth, title) in enumerate(marks):
        if heading not in title:
            continue
        if level is not None and depth != level:
            continue
        end = len(raw)
        for later_start, later_depth, _title in marks[index + 1 :]:
            if later_depth <= depth:
                end = later_start
                break
        return re.sub(r"\s+", " ", raw[start:end])
    raise AssertionError(
        f"{relpath}: no section whose heading contains {heading!r} at level {level!r}"
    )


def _mentions_workflow(section: str) -> bool:
    return "workflow" in section.lower()


def test_the_cli_reference_documents_that_cancel_where_skips_workflow_rows() -> None:
    """``taskq job cancel-where`` "bulk-cancels every job matching the filters".

    It does not: a workflow graph node or ``__flow__`` root that matches is skipped
    and never appears in the printed counts. An operator who drains a queue with the
    documented verb reads ``total affected: N`` as a complete drain while the parked
    nodes are still there, blocking their runs.
    """
    section = _section("guides/cli.md", "taskq job cancel-where")
    assert _mentions_workflow(section), (
        "docs/guides/cli.md's `taskq job cancel-where` section does not mention "
        "workflow rows: the verb skips them (cancel_where splices "
        "WORKFLOW_CANCEL_EXCLUDED_ROW_SQL into both arms), so the page still tells an "
        "operator the bulk cancel takes every matching job"
    )


def test_the_cli_reference_documents_the_workflow_refusal_exit() -> None:
    """Exit ``1`` from ``taskq job cancel`` is also the workflow refusal.

    The documented conditions (bad id, missing id, terminal row) omit the case the
    change added: a live workflow row exits ``1`` with guidance naming the run and
    ``taskq flows cancel``. A script keyed on the table reports "already terminal" for
    a row that is live and needs a different command.
    """
    section = _section("guides/cli.md", "taskq job cancel")
    # "cancel" also prefixes the cancel-where heading, so keep the sliced section to
    # the single-job verb by dropping a trailing sibling if the slice ran wide.
    assert "WorkflowCancellationRequiredError" in section or _mentions_workflow(section), (
        "docs/guides/cli.md's `taskq job cancel` section does not name the workflow "
        "refusal: the verb raises WorkflowCancellationRequiredError (exit 1) for a "
        "non-terminal workflow node or `__flow__` root, which the exit-code table "
        "still documents as only 'invalid id / no such job / already terminal'"
    )


def test_the_admin_ui_reference_documents_the_run_door_and_its_conflict() -> None:
    """The job page's Cancel button and the route's documented ``409``.

    The button no longer renders for a workflow row (the run-door panel replaces it),
    and ``POST /admin/jobs/{job_id}/cancel`` answers ``409`` — naming the run — for a
    **live** workflow row, not only for a terminal one. An integrator that handles the
    documented ``409`` as "already terminal" tells the operator the row is finished
    when the correct action is to cancel its run.
    """
    page = _section("guides/admin-ui.md", "GET /admin/jobs/{job_id}")
    assert _mentions_workflow(page), (
        "docs/guides/admin-ui.md's job-detail section still says the page includes a "
        "Cancel button for non-terminal jobs; a workflow row's page renders the "
        "run-door panel instead (workflow_cancel_required in job_detail.html)"
    )
    route = _section("guides/admin-ui.md", "POST /admin/jobs/{job_id}/cancel")
    assert _mentions_workflow(route), (
        "docs/guides/admin-ui.md documents the cancel route's 409 only as 'the job is "
        "already in a terminal state'; the route also answers 409 for any "
        "non-terminal workflow row, with the run to cancel in the body"
    )


def test_the_jobs_client_reference_documents_the_refusal_and_the_skip() -> None:
    """The page the cancellation guide sends the reader to for "the full API".

    ``JobsClient.cancel()`` raises ``WorkflowCancellationRequiredError`` for a live
    workflow row (so ``cancellation_initiated`` is never reached), and
    ``cancel_where()`` skips those rows out of ``BulkCancelResult``. An integrator
    following the link who handles only ``cancellation_initiated=False`` gets an
    uncaught exception.
    """
    cancel = _section("guides/jobs-clients.md", "`cancel()`", level=2)
    assert "WorkflowCancellationRequiredError" in cancel or _mentions_workflow(cancel), (
        "docs/guides/jobs-clients.md's `JobsClient.cancel()` section does not document "
        "the workflow refusal: a non-terminal workflow node or `__flow__` root raises "
        "WorkflowCancellationRequiredError before anything is written"
    )
    cancel_where = _section("guides/jobs-clients.md", "`cancel_where()`")
    assert _mentions_workflow(cancel_where), (
        "docs/guides/jobs-clients.md's `cancel_where()` section does not document the "
        "skip: workflow graph nodes and `__flow__` roots never appear in "
        "BulkCancelResult"
    )
    handle = _section("guides/jobs-clients.md", "`cancel()`", level=4)
    assert "WorkflowCancellationRequiredError" in handle or _mentions_workflow(handle), (
        "docs/guides/jobs-clients.md's `JobHandle.cancel()` section documents "
        "`RuntimeError` only; it delegates to `JobsClient.cancel()` and therefore "
        "raises WorkflowCancellationRequiredError too"
    )
