# ruff: noqa: S608  # Why: every schema interpolation is the fixture's hashed per-module identifier, never user input; every value is $-bound.
"""Probe (review I-20261128-c4ov, area ``operator-input-trust-boundary``):
what a CRAFTED ``cancel_workflow_run(reason=…, principal=…)`` does as it
crosses into ``jobs.metadata`` jsonb, ``jobs.error_message``, the worker's
cancel poll and the ``admin_audit`` row.

One test per sink claim the change makes:

* a control-character / markup / SQL-metacharacter / 12 000-character reason
  is bounded and control-escaped ONCE and lands identically on the root row,
  every targeted node, ``error_message`` and the poll's record columns;
* a bare credential-shaped principal is masked before it reaches the record
  (the same narrow transform the never-pruned audit column gets);
* the record's ``reason`` does not invent a reason the operator never stated
  (the audit row — the G4 authority for "who cancelled this and why" — says
  NULL for the same cancel);
* a reason carrying a codepoint no UTF-8 encoder accepts (what
  ``sys.argv``'s surrogateescape hands the CLI from a non-UTF-8 byte) does
  not abort the operator's safety verb.
"""

from __future__ import annotations

import json
from typing import Any
from uuid import UUID

import pytest

from taskq.backend._sql import POLL_CANCEL_FLAGS_SQL
from taskq.workflows.api._runner_exit import cancel_workflow_run
from tests._wf_fixtures import seed_flow, seed_running_node

pytestmark = pytest.mark.integration

#: Every control escape + a markup payload + SQL/shell metacharacters +
#: the length bound's far side. A real operator form can produce the short
#: head of this (a pasted log line, an apostrophe in a name); the length is
#: the boundary probe (max + 1).
HOSTILE_REASON: str = (
    'first line\nsecond line\ttabbed\x00\x07 <script>alert("x")</script> '
    '\'; DROP TABLE jobs; -- `$(id)` "quoted" ' + "Z" * 12_000
)

#: The two credential shapes the audit module's mask chain exists for: a raw
#: header VALUE (``Bearer <opaque>``) and a bare JWT — both are what the
#: admin-ui guide's worked auth dependency example returns.
BEARER_PRINCIPAL: str = "Bearer abc123def456ghi789"
JWT_PRINCIPAL: str = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJhbGljZSJ9.c2lnbmF0dXJlMTIz"


async def _metadata(conn: Any, schema: str, job_id: Any) -> dict[str, Any]:
    raw = await conn.fetchval(f'SELECT metadata FROM "{schema}".jobs WHERE id = $1', job_id)
    if raw is None:
        return {}
    decoded = json.loads(raw) if isinstance(raw, str) else raw
    assert isinstance(decoded, dict)
    return decoded


async def _record(conn: Any, schema: str, job_id: Any) -> dict[str, Any]:
    """The operator's record as it is stored on one row (absent → {})."""
    meta = await _metadata(conn, schema, job_id)
    record = meta.get("wf_cancel") or {}
    assert isinstance(record, dict), f"the record is not an object: {record!r}"
    return record


async def _audit_reason(conn: Any, schema: str, flow_id: Any) -> str | None:
    return await conn.fetchval(
        f'SELECT reason FROM "{schema}".admin_audit WHERE target_id = $1', str(flow_id)
    )


async def test_a_crafted_reason_is_bounded_escaped_and_identical_at_every_sink(
    wf_conn: Any, wf_schema: str, wf_pool: Any
) -> None:
    """One bound, one escape, every seat: a hostile reason may be trapped,
    bounded and surfaced — but it must never land RAW, never land UNBOUNDED,
    and never land DIFFERENTLY on the two rows and the poll the body reads.

    (The record rides ``metadata = metadata || $3::jsonb`` on the root and
    ``|| $2::jsonb`` on the nodes; ``error_message = $2`` on the root is the
    other seat of the same ``bound_reason`` value.)"""
    flow_id = await seed_flow(wf_conn, wf_schema, status="running")
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="a")
    holder = await wf_conn.fetchval(
        f'SELECT locked_by_worker FROM "{wf_schema}".jobs WHERE id = $1', node_id
    )

    stopped = await cancel_workflow_run(
        wf_pool,
        schema=wf_schema,
        flow_id=flow_id,
        reason=HOSTILE_REASON,
        principal="alice@example.com",
    )
    assert stopped >= 1, "the crafted reason must not stop the cancel from landing"

    root_record = await _record(wf_conn, wf_schema, flow_id)
    node_record = await _record(wf_conn, wf_schema, node_id)
    reason = root_record.get("reason")
    assert isinstance(reason, str), f"the root record carries no bounded reason: {root_record!r}"

    for where, record in (("root", root_record), ("node", node_record)):
        value = record.get("reason")
        assert isinstance(value, str), f"the {where} record lost its reason: {record!r}"
        assert "\x00" not in value, (
            f"the {where} record stored a RAW NUL — the bind should have refused it"
        )
        assert "\n" not in value, (
            f"the {where} record stored a RAW newline (log/render frame break)"
        )
        assert "\t" not in value, f"the {where} record stored a RAW tab"
        assert "\x07" not in value, f"the {where} record stored a RAW bell"
        assert "\\n" in value, (
            f"the {where} record must carry the VISIBLE escape, not a stripped byte"
        )
        assert len(value) <= 500, (
            f"the {where} record stored {len(value)} characters — the record's bound is 500"
        )
        assert value.endswith("more characters)"), (
            f"the {where} record's truncation is not NAMED: {value[-40:]!r}"
        )
        assert record.get("principal") == "alice@example.com"

    assert root_record == node_record, (
        "the operator's record must be the SAME document on the root and on every "
        f"targeted node — root={root_record!r} node={node_record!r}"
    )
    # The bound is a SHAPE pin, not an output encoding: SQL / shell / markup
    # metacharacters ride through verbatim. That is the `ctx.cancel_reason`
    # contract's stated limit (an escaping change here is a behaviour change
    # owed to the docs and the body authors, not a silent improvement).
    assert "'; DROP TABLE jobs; -- `$(id)`" in reason
    assert '<script>alert("x")</script>' in reason

    error_message = await wf_conn.fetchval(
        f'SELECT error_message FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert error_message == reason, (
        "the root flip's error_message and the record's reason are the same bounded "
        f"value (one seat, one bound) — error_message={error_message!r} record={reason!r}"
    )

    # The poll is how the value reaches the live body (ctx.cancel_reason).
    polled = await wf_conn.fetchrow(POLL_CANCEL_FLAGS_SQL.format(schema=wf_schema), holder)
    assert polled is not None, "the poll does not see the request it must serve"
    assert polled["cancel_reason"] == reason
    assert polled["cancel_principal"] == "alice@example.com"

    # The never-pruned audit row is the other seat of the same free text.
    audit_reason = await _audit_reason(wf_conn, wf_schema, flow_id)
    assert audit_reason is not None, "the cancel's audit row must land with it (the G4 law)"
    assert "\x00" not in audit_reason and "\n" not in audit_reason
    assert len(audit_reason) <= 512 and audit_reason.endswith("more characters)")


@pytest.mark.parametrize("principal", [BEARER_PRINCIPAL, JWT_PRINCIPAL])
async def test_a_bare_credential_principal_is_masked_before_it_reaches_the_record(
    wf_conn: Any, wf_schema: str, wf_pool: Any, principal: str
) -> None:
    """``jobs.metadata`` is a second never-pruned-by-the-tenant, admin-rendered
    store of the operator's identity: a credential-shaped bare principal must
    leave as the mask marker there exactly as it does in ``admin_audit`` —
    the record path calls the same normalizer, so a divergence is a durable
    credential disclosure on a row retention can keep."""
    flow_id = await seed_flow(wf_conn, wf_schema, status="running")

    await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=flow_id, reason="stop", principal=principal
    )

    record = await _record(wf_conn, wf_schema, flow_id)
    stored = record.get("principal")
    assert isinstance(stored, str)
    assert principal not in stored, f"the raw credential landed in jobs.metadata: {stored!r}"
    # The secret material specifically: the JWT's payload/signature segments
    # and the bearer token's opaque body must not survive.
    for fragment in principal.split()[-1].split("."):
        if len(fragment) >= 8:
            assert fragment not in stored, (
                f"credential material {fragment[:8]!r}… survived into the record: {stored!r}"
            )
    audit_subject = await wf_conn.fetchval(
        f'SELECT principal_subject FROM "{wf_schema}".admin_audit WHERE target_id = $1',
        str(flow_id),
    )
    assert stored == audit_subject, (
        "the record and the audit row must bind the SAME normalized subject "
        f"(one normalizer, two seats) — record={stored!r} audit={audit_subject!r}"
    )


async def test_the_wake_set_names_only_rows_that_still_have_a_holder(
    wf_conn: Any, wf_schema: str, wf_pool: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The post-COMMIT knock is aimed at the WORKERS holding rows the cancel
    left running: a row this statement already terminalised has no holder, so
    it must not be addressed.

    The wake set is the statement's own final ``SELECT … WHERE f.to_state =
    'running' AND f.locked_by_worker IS NOT NULL``. A wake set taken from the
    statement's whole ``RETURNING`` (the shape the rows' events/claim legs
    read) would spray the fleet channel once per cancelled pending node and
    aim a knock at the ``taskq_worker_…_None`` channel — the vanilla transport
    states the same rule at its own site (``if _locked_by_worker is not
    None``). Pinned at the wire, because the wire is where it costs."""
    from taskq.workflows.api import _runner_exit as exit_mod
    from tests._wf_fixtures import seed_join

    captured: list[tuple[list[str], list[str]]] = []

    async def _capture(conn: Any, sql: str, *params: object) -> None:
        channels, payloads = params
        captured.append((list(channels), list(payloads)))  # type: ignore[call-overload]  # Why: the caller's channel/payload pair, read as the producer passed it.

    monkeypatch.setattr(exit_mod, "fire_cancel_notify", _capture)
    flow_id = await seed_flow(wf_conn, wf_schema, status="running")
    await seed_running_node(wf_conn, wf_schema, flow_id, step_key="a")
    # A node row the cancel TERMINALISES (never ran, so it has no holder).
    await seed_join(wf_conn, wf_schema, flow_id, step_key="b")

    await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=flow_id, reason="stop", principal="alice@example.com"
    )

    assert len(captured) == 1, f"expected one knock round trip, got {len(captured)}"
    channels, payloads = captured[0]
    assert payloads, "the running node must still be woken"
    named = [json.loads(payload).get("worker_id") for payload in payloads]
    for worker_id in named:
        # The knock's whole purpose is to wake a HOLDER: naming anything that
        # is not a worker id (a terminalised row's NULL, rendered as "None")
        # addresses nobody.
        UUID(str(worker_id))
    assert all(not channel.endswith("_None") for channel in channels), (
        f"the knock targets a per-worker channel nobody can subscribe to: {channels!r}"
    )


async def test_an_absent_reason_is_not_fabricated_into_the_record(
    wf_conn: Any, wf_schema: str, wf_pool: Any
) -> None:
    """``ctx.cancel_reason`` is documented as "the operator's stated reason".

    An operator who types nothing into the form states nothing: the record
    must not put a reason in their mouth. The audit row for the same cancel
    stores NULL, and the constitution's one-source-of-truth rule says the
    second durable copy of one fact cannot disagree with the first."""
    flow_id = await seed_flow(wf_conn, wf_schema, status="running")

    await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=flow_id, reason=None, principal="alice@example.com"
    )

    record = await _record(wf_conn, wf_schema, flow_id)
    audit_reason = await _audit_reason(wf_conn, wf_schema, flow_id)
    assert audit_reason is None, (
        f"precondition: the audit row must store the operator's silence as NULL — got {audit_reason!r}"
    )
    assert record.get("reason") == audit_reason, (
        "the record invented a reason the operator never stated (and disagrees "
        f"with the audit row for the same cancel): record={record.get('reason')!r} "
        f"audit={audit_reason!r}"
    )


async def test_a_reason_with_an_unencodable_codepoint_does_not_abort_the_cancel(
    wf_conn: Any, wf_schema: str, wf_pool: Any
) -> None:
    """The operator's cancel is the safety verb: a free-text shape defect in
    the reason must never make it fail WHOLE and opaque.

    ``taskq flows cancel --reason "$(some non-UTF-8 text)"`` reaches the verb
    as a lone surrogate (POSIX argv's ``surrogateescape``), which is the
    sibling of the NUL defect ``taskq.audit.bound_reason`` was introduced to
    fix: the record's jsonb bind (``dumps_jsonb_str``) refuses it, so the
    cancel must sanitize it into the visible escape rather than refuse."""
    flow_id = await seed_flow(wf_conn, wf_schema, status="running")
    # b"caf\xe9" through sys.argv: exactly what a latin-1 copy/paste yields.
    reason = "caf\udce9 stop"

    try:
        await cancel_workflow_run(
            wf_pool, schema=wf_schema, flow_id=flow_id, reason=reason, principal="alice@example.com"
        )
    except Exception as exc:
        status = await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow_id
        )
        pytest.fail(
            "the operator's cancel was refused by its own sanitisation "
            f"({type(exc).__name__}: {exc}); the run root is still {status!r}"
        )

    root_status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert root_status == "cancelled", f"the cancel never landed: root={root_status!r}"
    record = await _record(wf_conn, wf_schema, flow_id)
    stored = record.get("reason")
    assert isinstance(stored, str) and "caf" in stored, (
        f"the sanitized reason must keep the operator's text visible — got {stored!r}"
    )
    assert "\udce9" not in stored, "the lone surrogate must be escaped, never bound raw"
