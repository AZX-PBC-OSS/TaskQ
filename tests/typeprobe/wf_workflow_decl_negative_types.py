"""NEGATIVE TYPE PROBES — the workflow DECLARATION door (the typed
decorator's outermost face).

The typed-doors law's first line: the type story cannot die at the first
line the user writes. ``@app.workflow``'s parameter is
``Callable[[], Promise[R]]`` — :class:`Promise` is COVARIANT, so every
``Promise[X]`` satisfies the door (R carried intact through the generic),
and the OLD declaration face — a build function declared ``-> object``,
left unannotated, or ``async`` — is a STATIC ERROR at the decoration
site, on both pinned checkers. The probes:

* ``probe_object_decl`` — the fleet's pre-door shape, ``def f() ->
  object`` while actually returning ``build(...)``'s ``Promise[R]``: the
  erasure is refused AT the DECORATION (pyright ``reportArgumentType``,
  ty ``invalid-argument-type`` — the decorator line).
* ``probe_object_decl_direct`` — the same lie through the direct-call
  form (the decorator returned, then applied): the parameter's type is
  checked at the argument, not just at the ``@`` application.
* ``probe_async_decl`` — an ``async def`` builder: the build function is
  SYNC and PURE (the recorder's verbs never await); a coroutine return
  is not a ``Promise`` — the same refusal. (The UNANNOTATED builder is
  the one face the checkers defer on — an implicitly-typed function
  skips the decorator's parameter check — so the corpus cannot pin it;
  the DECLARED erasure is the door's own refusal, and the compile's
  ``TypeError`` keeps the unannotated None return's runtime face.)

The GREEN face (clean lines, the two-faces boundary): a ``-> Promise[Report]``
decl and a ``-> Promise[object]`` decl both pass UNMARKED — covariance is
the acceptance, not an ``Any`` escape hatch.

The redaction checks hold the two hook shapes apart: the workflow's
``redact=`` is a per-value string hook and refuses a document hook, the
``HitlClient``'s is a document hook and refuses a string one. The actor
checks keep the removed ``capture_policy=`` / ``capture=`` / ``redact=``
options refused, so a declaration no runtime path reads cannot come back
as a silently accepted argument.
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel

from taskq.connections import CheckoutPool
from taskq.workflows import HitlClient, Promise, WorkflowApp, build, step


class Ingest(BaseModel):
    doc_id: str


class Report(BaseModel):
    ref: str


async def _body(ctx: object, params: Ingest) -> Report:
    return Report(ref=params.doc_id)


def probe_object_decl_refused() -> None:
    """The recorded finding: the fleet's ``-> object`` decl declares the
    erasure while the body returns ``build(...)``'s ``Promise[R]`` — the
    decorator refuses it at the decoration site (the marker trails the
    decorator line, the line both checkers name)."""
    app = WorkflowApp()

    @app.workflow(
        "probe_object_decl"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the -> object decl refused at the decoration
    def probe_object_decl() -> object:
        wired = step(_body, Ingest(doc_id="d"), key="fetch")
        return build(wired)

    _ = app


def probe_object_decl_direct_refused() -> None:
    """The direct-call form: the decorator returned, then applied — the
    parameter's type is checked at the ARGUMENT (the same refusal, the
    call's own line)."""
    app = WorkflowApp()

    def bad_builder() -> object:
        wired = step(_body, Ingest(doc_id="d"), key="fetch")
        return build(wired)

    app.workflow("probe_direct_decl")(
        bad_builder
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the -> object decl refused at the argument
    _ = app


def probe_async_decl_refused() -> None:
    """The build function is SYNC and PURE — an ``async def`` builder
    returns a coroutine, never a ``Promise``: refused at the decoration
    (the old annotation accepted it in silence)."""
    app = WorkflowApp()

    @app.workflow(
        "probe_async_decl"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the async decl's coroutine is not a promise
    async def probe_async_decl() -> object:
        wired = step(_body, Ingest(doc_id="d"), key="fetch")
        return build(wired)

    _ = app


def probe_typed_decls_green() -> None:
    """The green face (clean lines — no marker, no error): the concrete
    ``Promise[Report]`` decl and the covariant ``Promise[object]`` decl
    both satisfy the door; R rides the generic into the registry."""
    app = WorkflowApp()

    @app.workflow("probe_green_concrete")
    def probe_green_concrete() -> Promise[Report]:
        wired = step(_body, Ingest(doc_id="d"), key="fetch")
        return build(wired)

    @app.workflow("probe_green_covariant")
    def probe_green_covariant() -> Promise[object]:
        wired = step(_body, Ingest(doc_id="d"), key="fetch")
        return build(wired)

    _ = app


# ── The redaction hooks: two surfaces, two shapes ──────────────────────
#
# ``@app.workflow(redact=...)`` is the per-value hook the capture and hold
# chains compose (one string in, one string out). ``HitlClient(redact=...)``
# is the read-side document hook (the whole decoded payload in, the document
# to render out). Each surface refuses the other's shape: a document hook
# declared on the workflow would be called with a string, and a string hook
# handed to the client would be called with a dict.


def _mask_value(text: str) -> str:
    return text


def _mask_document(document: dict[str, Any]) -> dict[str, Any]:
    return document


def workflow_value_hook_accepted() -> None:
    """The green face: the workflow's declared hook is a per-value one."""
    app = WorkflowApp()

    @app.workflow("workflow_value_hook_accepted", redact=_mask_value)
    def value_hook_flow() -> Promise[Report]:
        wired = step(_body, Ingest(doc_id="d"), key="fetch")
        return build(wired)

    _ = app


def workflow_document_hook_refused() -> None:
    """A document hook on the workflow decorator is refused: the chain
    hands it one string, so accepting it would hand the author's
    dict-walk a str and fail at the first failure row."""
    app = WorkflowApp()

    @app.workflow(
        "workflow_document_hook_refused", redact=_mask_document
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type, no-matching-overload): the workflow's redact hook is one string in, one string out
    def document_hook_flow() -> Promise[Report]:
        wired = step(_body, Ingest(doc_id="d"), key="fetch")
        return build(wired)

    _ = app


def hitl_document_hook_accepted(pool: CheckoutPool, schema: str) -> None:
    """The green face: the client's hook receives the whole document."""
    _ = HitlClient(pool, schema=schema, redact=_mask_document)


def hitl_value_hook_refused(pool: CheckoutPool, schema: str) -> None:
    """A per-value hook on the client is refused: the read side hands it
    the decoded payload document, never a single string."""
    _ = HitlClient(
        pool, schema=schema, redact=_mask_value
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): HitlClient's redact hook receives the decoded payload document


# ── The actor handle declares placement and capacity, never capture ────
#
# The capture policy and the redaction hook belong to the workflow. These
# checks keep the removed actor options removed: a caller that writes one
# gets a static error instead of a declaration no runtime path reads.


def actor_capture_policy_refused() -> None:
    app = WorkflowApp()
    app.actor(
        capture_policy="all"
    )  # MUST_ERROR(reportCallIssue, unknown-argument, no-matching-overload): the capture policy is a workflow-level declaration
    _ = app


def actor_capture_alias_refused() -> None:
    app = WorkflowApp()
    app.actor(
        capture="all"
    )  # MUST_ERROR(reportCallIssue, unknown-argument, no-matching-overload): the capture alias is a workflow-level declaration
    _ = app


def actor_redact_hook_refused() -> None:
    app = WorkflowApp()
    app.actor(
        redact=_mask_value
    )  # MUST_ERROR(reportCallIssue, unknown-argument, no-matching-overload): the redaction hook is a workflow-level declaration
    _ = app
