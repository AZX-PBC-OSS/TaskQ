"""The API gather probes: the honest shapes.

* The heterogeneous gather keeps the union element type when the list is
  annotated at the call site (`Promise[list[Report | Config]]`, sound:
  the element type preserved as the union); an unannotated mixed list
  literal is not promised across type checkers, so the green probe pins
  the union shape through the annotated form.
* The explicit upcast (`list[Promise[object]]`) is the documented form
  for a consumer that wants the object-typed list; the upcast is the
  caller's, at the list.
* The residual slot's door: a REAL promise in the residual slot is the
  checker's MUST_ERROR (the residual wants produces-nothing;
  ``Exit[DoneT] <= Never`` is false). The exited promise's accounting is
  ``sink(p)``, the docstring's truth (the runner_exit module's).
"""

from __future__ import annotations

from typing import Any, assert_type

from pydantic import BaseModel

from taskq.workflows import Promise, WorkflowApp, build, gather, sink, step


class Report(BaseModel):
    ref: str


class Config(BaseModel):
    name: str


class Ingest(BaseModel):
    doc_id: str


async def report_body(ctx: Any, params: Ingest) -> Report:
    return Report(ref=params.doc_id)


async def config_body(ctx: Any) -> Config:
    return Config(name="c")


# ── the heterogeneous gather: the union via the annotated list (green) ───


async def probe_heterogeneous_gather_infers_the_union() -> None:
    """The heterogeneous list keeps the UNION element type when the list is
    annotated at the call site (the element type preserved as the union;
    an unannotated mixed list literal is not promised across type
    checkers)."""
    app = WorkflowApp()

    @app.workflow("probe_hetero_union")
    def probe_hetero_union() -> Promise[object]:
        p_report = step(report_body, Ingest(doc_id="d"), key="r")
        p_config = step(config_body, key="c")
        mixed: list[Promise[Report | Config]] = [p_report, p_config]
        joined = gather(mixed)
        assert_type(joined, Promise[list[Report | Config]])
        return build(joined)


# ── the explicit upcast: the documented form (green) ─────────────────────


async def probe_heterogeneous_gather_explicit_upcast() -> None:
    """The documented upcast form (for a consumer that wants the
    object-typed list): the upcast is the CALLER'S, at the list."""
    app = WorkflowApp()

    @app.workflow("probe_hetero_explicit")
    def probe_hetero_explicit() -> Promise[object]:
        p_report = step(report_body, Ingest(doc_id="d"), key="r")
        p_config = step(config_body, key="c")
        mixed: list[Promise[object]] = [p_report, p_config]
        joined = gather(mixed)
        assert_type(joined, Promise[list[object]])
        return build(joined)


# ── the residual slot never takes a real promise (red) ──────────────────


async def probe_residual_takes_real_promise() -> None:
    """The residual slot's door: a REAL promise in the residual slot is
    the checker's error (the residual wants produces-nothing —
    ``Exit[DoneT] <= Never`` is false). The honest accounting is
    ``sink(p)``. The trailing marker BELOW asserts the red — this prose
    names the convention without carrying the marker's literal (a
    docstring line is never a marker; the gate asserts trailing-code
    comments only)."""
    app = WorkflowApp()

    @app.workflow("probe_residual")
    def probe_residual() -> Promise[object]:
        p_report = step(report_body, Ingest(doc_id="d"), key="r")
        other = step(config_body, key="c")
        sink(other)
        return build(
            p_report, other
        )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the residual slot wants a produces-nothing handle — a real promise never fits


async def main() -> None:
    await probe_heterogeneous_gather_infers_the_union()
    await probe_heterogeneous_gather_explicit_upcast()
    await probe_residual_takes_real_promise()
