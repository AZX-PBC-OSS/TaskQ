# ruff: noqa: S608  # Why: the schema interpolation is the fixture's hashed per-module identifier; every value is $-bound.
"""The operator-cancel record's SHAPE LAW, where the record's own claims and
the audit leaf's documented contract part company with the code.

Two related claims this change's record path makes about itself:

* ``taskq.audit.bound_reason`` — the one bound every seat of the operator's
  reason inherits — documents a *named* truncation: "an over-cap reason
  carries the house's ``... (N more characters)`` marker ... so a bounded row
  never masquerades as a whole one"
  (:func:`taskq.audit.bound_reason`). ``N`` is what lets an operator judge
  whether raising the bound would recover the text, exactly the reason
  ``taskq.obs._redact_exc._bound_message`` reports the count at all.

* ``taskq.audit.principal_subject`` documents that every principal shape
  resolves to a subject, "with the explicit ``ANONYMOUS_SUBJECT`` for the
  no-auth case rather than a crash or an **empty string**". The run cancel
  writes that resolution into ``admin_audit.principal_subject`` *and* into
  ``metadata.wf_cancel.principal`` on the root and every node.

Both claims are held by the tests below: the first pins the marker's count
against the text it actually dropped (including the decimal-width rollover at
which a naively widened marker reports one character too few), the second pins
the blank-principal resolution end to end, through the run's stored record and
the never-pruned ``admin_audit`` row.
"""

from __future__ import annotations

import json
import re
from typing import Any

import pytest

from taskq.audit import ANONYMOUS_SUBJECT, bound_reason, principal_subject
from taskq.workflows.api._runner_exit import cancel_workflow_run
from tests._wf_fixtures import seed_flow

_MARKER = re.compile(r"\.\.\. \((\d+) more characters\)")


async def _stored_record(conn: Any, schema: str, job_id: Any) -> dict[str, Any]:
    """The operator's record as it is stored on the run's root row."""
    raw = await conn.fetchval(f'SELECT metadata FROM "{schema}".jobs WHERE id = $1', job_id)
    decoded = json.loads(raw) if isinstance(raw, str) else raw
    return (decoded or {}).get("wf_cancel") or {}


def test_the_truncation_marker_names_the_characters_it_dropped() -> None:
    """``N`` must be the count of characters the bound actually dropped.

    The marker is written by ``bound_reason`` into the ``jobs.error_message``
    of the cancelled run, into ``metadata.wf_cancel.reason`` on the root and
    every targeted node (the value ``ctx.cancel_reason`` returns), and into
    the never-pruned ``admin_audit.reason``. It is the reader's only signal
    that the stored text is not the whole text, so an under-reported count
    silently misstates how much of the operator's reason is missing.

    A realistic trigger: the CLI/API cancel doors put no ``maxlength`` on
    ``--reason`` (the admin run page renders no cancel affordance at all —
    "the cancel itself lives on the CLI/API doors"), so pasting a stack
    trace is the ordinary way an over-cap reason arrives.
    """
    # 575 -> 576 is the decimal-width rollover: the marker's widening from
    # two to three digits changes the kept prefix as well as the count.
    for total in (501, 505, 520, 575, 576, 12_000):
        bounded = bound_reason("Z" * total, 500)
        assert bounded is not None
        assert len(bounded) <= 500, (
            f"the durable reason bound overshot 500 characters at total={total}: {len(bounded)}"
        )
        match = _MARKER.search(bounded)
        assert match is not None, f"an over-cap reason carries no marker: {bounded[-40:]!r}"
        claimed = int(match.group(1))
        kept = bounded[: match.start()]
        actually_dropped = total - len(kept)
        assert claimed == actually_dropped, (
            f"a {total}-character reason reports {claimed} dropped characters but the bound "
            f"kept {len(kept)} and dropped {actually_dropped}"
        )


@pytest.mark.integration
async def test_a_blank_principal_is_resolved_to_the_anonymous_subject(
    wf_conn: Any, wf_schema: str, wf_pool: Any
) -> None:
    """An empty principal must not be stored as the cancel's attribution.

    ``principal_subject`` accepts any auth dependency a host passes, and its
    contract is that every shape resolves to a subject — the explicit
    ``ANONYMOUS_SUBJECT`` rather than "a crash or an empty string" — precisely
    so a reader never confuses an unattributed row with an attributed one.

    The run cancel stores that resolution in two never-pruned-by-the-tenant
    places (``admin_audit.principal_subject`` and ``metadata.wf_cancel`` on
    the root and every node), where a blank subject is indistinguishable from
    a row someone failed to attribute. A host dependency returning ``""`` is
    the documented supported shape ("a host application may pass any
    dependency"), and it is what the empty-string promise exists for.
    """
    flow_id = await seed_flow(wf_conn, wf_schema, status="running")

    await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=flow_id, reason="stop", principal=""
    )

    record = await _stored_record(wf_conn, wf_schema, flow_id)
    subject = await wf_conn.fetchval(
        f'SELECT principal_subject FROM "{wf_schema}".admin_audit WHERE target_id = $1',
        str(flow_id),
    )
    assert record.get("principal") == ANONYMOUS_SUBJECT, (
        f"the run's record attributed the cancel to a blank principal: {record.get('principal')!r}"
    )
    assert subject == ANONYMOUS_SUBJECT, (
        f"the audit row attributed the cancel to a blank principal: {subject!r}"
    )


def test_no_blank_principal_shape_resolves_to_an_empty_subject() -> None:
    """A blank principal is the no-auth case in every shape it can arrive in.

    ``principal_subject``'s contract is that every principal shape resolves to
    a subject, "with the explicit ``ANONYMOUS_SUBJECT`` for the no-auth case
    rather than a crash or an empty string". The two blank shapes are a ``str``
    dependency that answered ``""`` and a typed principal whose ``subject`` is
    ``""``; both used to fall through to the object's own rendering, storing
    either ``""`` or a repr where a reader expects an attribution.
    """
    from types import SimpleNamespace

    assert principal_subject("") == ANONYMOUS_SUBJECT
    assert principal_subject(SimpleNamespace(subject="")) == ANONYMOUS_SUBJECT

    # The controls: an ordinary principal of either shape is untouched.
    assert principal_subject("ops@example.com") == "ops@example.com"
    assert principal_subject(SimpleNamespace(subject="ops@example.com")) == "ops@example.com"
