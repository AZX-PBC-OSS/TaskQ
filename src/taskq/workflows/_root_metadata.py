"""The workflow root's engine-owned metadata keys, and the refusal that keeps
callers out of them.

``FlowRunner.create_flow(root_metadata_extra=…)`` is a public seam for a
caller's own provenance stamps (a child root's parent pointers, an operator's
correlation id). A handful of root metadata keys are not provenance, though:
the engine reads them back as durable policy, so a caller-written value would
either be skipped by the validation that produced it or split one run into two
cohorts — this create's rows at one setting and every later reader at another.

The refusal is at the boundary, before the create transaction opens, so a bad
stamp never writes a root. Two keys have their own owning declaration surfaces
(``priority=`` on ``create_flow`` and ``run_reservations=`` on the workflow)
and therefore name that remedy; the rest are engine internals a caller has no
reason to write.
"""

from __future__ import annotations

from typing import Final

from taskq.constants import ROOT_JOB_ID_METADATA_KEY
from taskq.workflows._capability import WF_RUN_RESERVATION_LINEAGE_KEY
from taskq.workflows._effects import (
    TERMINAL_EFFECT_METADATA,
    WF_ON_TERMINAL_KEY,
    WF_ON_TERMINAL_PENDING_KEY,
)
from taskq.workflows._sql_barrier import WF_CHAIN_BARRIER_KEY

__all__ = [
    "RESERVED_ROOT_METADATA_KEYS",
    "refuse_reserved_root_metadata",
]

#: Why each reserved key cannot be caller-written. A dict (rather than a bare
#: frozenset) so the refusal can tell the caller which argument owns the value.
_RESERVED_KEY_REASONS: Final[dict[str, str]] = {
    "flow_id": (
        "the root's own flow identity, stamped by the run-key claim and read by "
        "every flow-scoped statement; a caller-written value detaches the run from "
        "its own node rows"
    ),
    "workflow": (
        "the registered workflow name the sweep checks a healed join's step body "
        "against; a caller-written value names a definition the run never compiled"
    ),
    "wf_priority": (
        "the run's durable priority stamp, owned by the priority= argument (the "
        "only place it is domain-checked and written to the create's static rows). "
        "Pass priority= instead"
    ),
    "run_reservations": (
        "the run's durable strict-reservation stamp, resolved from the workflow's "
        "own run_reservations= declaration against the run's input. Declare "
        "run_reservations= on the workflow instead"
    ),
    WF_CHAIN_BARRIER_KEY: (
        "the run's barrier declaration, stamped from the workflow's own graph; a "
        "caller-written value arms a barrier the run never compiled"
    ),
    TERMINAL_EFFECT_METADATA: (
        "the terminal effect's dispatch marker, written when the engine "
        "materializes the declaration; a caller-written value exempts a node from "
        "the dispatch fences"
    ),
    WF_ON_TERMINAL_KEY: (
        "the run-level terminal hook's static binding, stamped from the workflow's "
        "own on_terminal= declaration"
    ),
    WF_ON_TERMINAL_PENDING_KEY: (
        "the run-level terminal hook's settlement marker, owned by the settlement "
        "door that strips it"
    ),
    WF_RUN_RESERVATION_LINEAGE_KEY: (
        "the run's durable reservation-lineage stamp, derived from the workflow's "
        "own run_reservations= declaration and from the spawning parent's stamp. A "
        "caller-written value either fences an unguarded run onto a schema-3 fleet "
        "or drops a guarded descendant's inherited floor"
    ),
    ROOT_JOB_ID_METADATA_KEY: (
        "the job-tree root stamp owned by the enqueue boundary; a caller-written "
        "value plants the run in another job's tree, whose descendant progress "
        "readers would then trust the forged lineage"
    ),
    "wf_fork": (
        "the fork lineage and request fingerprint owned by fork_run; a "
        "caller-written value can forge lineage or defeat idempotent request "
        "conflict detection"
    ),
}

#: Every root metadata key a caller may not write through
#: ``root_metadata_extra``.
RESERVED_ROOT_METADATA_KEYS: Final[frozenset[str]] = frozenset(_RESERVED_KEY_REASONS)


def refuse_reserved_root_metadata(extra: dict[str, object] | None) -> None:
    """Refuse a caller-supplied root metadata stamp the engine owns.

    Reports every reserved key present (sorted, so the message is stable
    regardless of the caller's dict order) together with the argument or
    declaration that owns it. A clean extra dict is left untouched.
    """
    if not extra:
        return
    blocked = sorted(RESERVED_ROOT_METADATA_KEYS.intersection(extra))
    if not blocked:
        return
    details = "; ".join(f"{key!r} — {_RESERVED_KEY_REASONS[key]}" for key in blocked)
    raise ValueError(
        f"create_flow: root_metadata_extra must not carry engine-owned keys: {details}"
    )
