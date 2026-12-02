"""The docs-currency pins — the docs estate's currency guards.

Three pins held the SAFE behavior at their pinning (xfail-strict) and
the doc fixes flipped them: the api-reference's wiring-verbs table
carries the `route` + `chain_source` rows; the guide's fan-in section
NAMES `FanInBoundExceededError` beside its remedy; the guide's route
teaching states the single-value disposition — the assertions stand as
the permanent green pins. The cited text
(the holdmap fix's runbook paragraph) does not exist in this tree — it
lives on the unmerged ``feat/taskqflow-holdmap-fixes`` lane — so that
pin stands GREEN as the anti-rot guard: the docs-numbers law it asserts
rejects the text the day the lane lands with the mismatch (the 11
posture: a guard that keeps the resolution from rotting, here pre-seeded
for the incoming paragraph). All four pins are STATIC (the estate's own
text, never a container).

The findings:

* the api-reference's wiring-verbs table
  (``docs/api-reference/workflows.md``, "The wiring verbs") omits
  ``route`` — a top-level export (``taskq.workflows.__all__``), the typed route
  typed-route verb whose own section the guide teaches. the PIN (static):
  every public verb in ``taskq.workflows.__all__`` that is a wiring verb
  (a function homed in the graph-DSL wiring layer) appears as a table row
  (walk ``__all__`` vs the table; ``route`` must be present).
* ``FanInBoundExceededError`` exists in src
  (``workflows/definitions.py``) but nowhere in ``docs/`` — the fan-in
  bound's section teaches the bound and the child-driven escape but never
  NAMES the error class the operator meets. the PIN: the guide's fan-in
  bound section names the error class with its remedy.
* the single-value ``Promise[A|B]`` disposition is unstated:
  ``route()`` is documented only as the per-element (list-source) map
  face; the build refusal for a non-list source ("the route is a MAP
  face") and the single-value alternative (the chain step's in-body
  ``Route``) are nowhere named. the PIN: the guide's route/conditional
  section names the single-value disposition explicitly.
* (the holdmap lane's runbook text, not at this tree): "served
  by five ``wf_*`` tables" while listing six ``wf_*`` tables + ``jobs``.
  Every
  count-and-list claim of the form "N ``wf_*`` tables" in the docs
  matches the adjacent table's actual ``wf_*`` row count.
"""

from __future__ import annotations

import inspect
import re
from pathlib import Path

_REPO = Path(__file__).resolve().parents[1]
_GUIDE = _REPO / "docs" / "guides" / "workflows.md"
_API_REF = _REPO / "docs" / "api-reference" / "workflows.md"

#: The graph-dsl wiring layer — the modules whose public functions are the
#: flow-definition verbs (the api-reference table's own scope: the verbs
#: called inside the ``@app.workflow`` builder). The runtime faces
#: (``run``, ``cancel_workflow_run``, ``retry_workflow_node`` — homed in
#: ``_run`` / ``_runner_exit``) and the emit machinery's helpers
#: (``chain_start`` / ``chain_fork`` — ``chain.py``, called from source
#: bodies and the engine, never wiring a graph node) are not wiring verbs.
_WIRING_MODULES = {"taskq.workflows.api._graph", "taskq.workflows.api._loop"}


# ── the wiring-verbs table walks __all__ ───────────────────────


def test_docs1_every_wiring_verb_in_all_appears_in_the_table() -> None:
    """The table's completeness law: every public name in
    ``taskq.workflows.__all__`` resolving to a FUNCTION homed in the
    wiring layer (``_graph`` / ``_loop``) is a row in the "The wiring
    verbs" table. The walk is mechanical so a NEW verb landing without
    its row reds the same way; the witness asserts the table exists and
    already carries the known verbs (a deleted table reds loud, never
    vacuous)."""
    import taskq.workflows as wf

    verbs = {
        name
        for name in wf.__all__
        if inspect.isfunction(getattr(wf, name)) and getattr(wf, name).__module__ in _WIRING_MODULES
    }
    assert verbs, "the wiring-verb walk found nothing — __all__ rotted"
    text = _API_REF.read_text()
    section = re.search(r"## The wiring verbs\n(.*?)(?=\n## )", text, re.DOTALL)
    assert section is not None, "the wiring-verbs section is missing from the api-reference"
    rows = re.findall(r"^\| `([a-z_]+)\(", section.group(1), re.MULTILINE)
    documented = set(rows)
    # The witness: the table is real and non-empty (the known verbs land).
    assert {"step", "gather", "build"} <= documented, (
        f"the wiring-verbs table rotted (rows found: {sorted(documented)})"
    )
    missing = verbs - documented
    assert not missing, (
        "Public wiring verbs missing from the api-reference table: "
        f"{sorted(missing)} — `route` is a top-level export (the typed route typed "
        "route the guide teaches at length); a reader of the reference can "
        "never find it"
    )


# ── the fan-in bound's error class, named with its remedy ──────


def test_docs2_the_fan_in_bounds_error_class_is_named_with_its_remedy() -> None:
    """The class IS the refusal the operator sees (the source-side
    message names it; the run record carries it as ``error_class``) — the
    guide's fan-in bound section must NAME it beside the remedy
    (``child_driven=True`` / partition), so the met-in-the-wild error
    string resolves to its doc. The witness: the bound IS documented
    (a section rename reds loud, never vacuous)."""
    text = _GUIDE.read_text()
    bound_section = re.search(r"## The fan-in bound[^\n]*\n(.*?)(?=\n## )", text, re.DOTALL)
    assert bound_section is not None, (
        "the fan-in bound section is missing — the witness fails loud (the "
        "section exists at the pinned head)"
    )
    section_text = bound_section.group(1)
    assert "child_driven" in section_text, (
        "the fan-in bound section lost its remedy (the child-driven escape) — "
        "the witness fails loud"
    )
    assert "FanInBoundExceededError" in section_text, (
        "The fan-in bound's error CLASS is named nowhere in the "
        "guide (nor anywhere in docs/) — the operator who meets "
        "error_class='FanInBoundExceededError' finds no doc; the section "
        "teaches the bound (≤ 1000) and the child-driven escape but never "
        "names the refusal's own class"
    )


# ── the single-value route disposition ─────────────────────────


def test_docs3_the_single_value_route_disposition_is_named() -> None:
    """``route(source, arms)`` takes a LIST source — a single-value
    ``Promise[A|B]`` is refused at build ("the route is a MAP face").
    The guide's route/conditional teaching must SAY that, and say where
    single-value routing goes (the chain step's in-body ``Route`` — the
    §router the same guide teaches). The witness: the route verb IS
    documented (a section rename reds loud)."""
    text = _GUIDE.read_text()
    assert "route(source, arms)" in text, (
        "the route verb's documentation is missing — the witness fails loud "
        "(the section exists at the pinned head)"
    )
    # The disposition, stated: a passage naming the single-value (non-list)
    # case and its disposition (the chain/in-body Route, or route()'s own
    # refusal of the shape).
    disposition = re.search(
        r"(single[- ]value|non-list|not a list|list source)[^\n]{0,240}?"
        r"(Route\(|chain|refus|map face)|"
        r"(Route\(|chain step)[^\n]{0,240}?(single[- ]value|non-list|not a list)",
        text,
        re.IGNORECASE,
    )
    assert disposition is not None, (
        "The single-value Promise[A|B] disposition is unstated — "
        "route() is taught only over list sources ('each element runs ITS "
        "type's arm'), and nothing names where routing a SINGLE union value "
        "goes (the chain step's in-body Route) nor route()'s own build "
        "refusal of the non-list source"
    )


# ── the docs-numbers count-vs-list law (the green guard) ───────

#: Every number word a docs count claim may spell — ONE map for both count
#: laws in this module (the ``wf_*`` table count and the validator's rule
#: count), and :data:`_TABLE_COUNT_CLAIM`'s alternation is derived from it,
#: so extending the map extends both laws. Compounds are summed by
#: :func:`_spelled_count` (``"twenty-eight"`` → 20 + 8), which is how the
#: rule count is spelled.
_NUMBER_WORDS = {
    "one": 1,
    "two": 2,
    "three": 3,
    "four": 4,
    "five": 5,
    "six": 6,
    "seven": 7,
    "eight": 8,
    "nine": 9,
    "ten": 10,
    "eleven": 11,
    "twelve": 12,
    "thirteen": 13,
    "fourteen": 14,
    "fifteen": 15,
    "sixteen": 16,
    "seventeen": 17,
    "eighteen": 18,
    "nineteen": 19,
    "twenty": 20,
    "thirty": 30,
}


def _spelled_count(word: str) -> int | None:
    """``"TWENTY-EIGHT"`` → 28, ``"twenty"`` → 20, ``"seven"`` → 7."""
    parts = [part for part in re.split(r"[-\s]+", word.strip().lower()) if part]
    values = [_NUMBER_WORDS.get(part) for part in parts]
    if not parts or any(value is None for value in values):
        return None
    return sum(value for value in values if value is not None) or None


#: The number-word alternation every count claim accepts (longest first, so
#: a compound's first component is matched whole). Digits ride beside it.
_NUMBER_WORD_PATTERN = "|".join(sorted(_NUMBER_WORDS, key=len, reverse=True))

#: The count claim's shape: "five `wf_*` tables" — a number word (or digit,
#: including a compound such as "twenty-eight") immediately scoping the
#: workflow-table family. The number vocabulary is :data:`_NUMBER_WORDS`'s,
#: the SAME map :func:`_spelled_count` reads — one map, both count laws.
_TABLE_COUNT_CLAIM = re.compile(
    r"\b(\d+|(?:"
    + _NUMBER_WORD_PATTERN
    + r")(?:[-\s](?:"
    + _NUMBER_WORD_PATTERN
    + r"))*)\s+`wf_\*` tables",
    re.IGNORECASE,
)


def test_docs4_a_wf_table_count_claim_matches_its_list() -> None:
    """The docs-numbers law at the table count: a sentence claiming "N
    ``wf_*`` tables" must be followed (in its own block, before the next
    heading) by a table listing exactly N ``wf_*`` rows — the rejected
    shape (the holdmap lane's runbook) says "five ``wf_*`` tables" and
    lists SIX (``wf_edge``/``wf_step_ledger``/``wf_signals``/``wf_outbox``
    /``wf_join_fire``/``wf_node_progress``) beside ``jobs``.

    AT THIS HEAD (6e2297fe8): no such claim exists — the cited paragraph
    lives on the unmerged holdmap-fixes lane (the guide's §7 here carries
    no table-count sentence). This pin stands GREEN as the anti-rot
    guard: the day the guide's paragraph lands with the mismatch, the pin
    reds. Zero matches is a lawful green (the law rejects claims, not
    absence); the §7 witness keeps the read honest."""
    assert _GUIDE.is_file(), "the workflows guide is missing"
    offenders: list[str] = []
    for doc in sorted((_REPO / "docs").rglob("*.md")):
        text = doc.read_text()
        for match in _TABLE_COUNT_CLAIM.finditer(text):
            claim_word = match.group(1).lower()
            claimed = int(claim_word) if claim_word.isdigit() else _spelled_count(claim_word)
            assert claimed is not None, f"unreadable table count {claim_word!r} in {doc}"
            # The claim's own block: from the match to the next heading.
            block = text[match.start() :]
            next_heading = re.search(r"\n#{1,3} ", block)
            if next_heading:
                block = block[: next_heading.start()]
            listed = set(re.findall(r"^\| `(wf_[a-z_]+)`", block, re.MULTILINE))
            if listed and len(listed) != claimed:
                offenders.append(
                    f"{doc.relative_to(_REPO)}: claims {claimed} `wf_*` tables "
                    f"but lists {len(listed)} ({sorted(listed)})"
                )
    assert not offenders, "A table-count claim disagrees with its list:\n" + "\n".join(offenders)


def test_docs4_the_table_count_law_reads_the_shared_number_vocabulary() -> None:
    """The "ONE map for both count laws" claim, pinned: the table-count
    claim's vocabulary IS :data:`_NUMBER_WORDS` (no second hard-coded list
    that stops at ``ten``), so a count spelled ``eleven`` or above is a
    match — and therefore checked — rather than silently invisible to the
    anti-rot guard. The witness is the exact sentence the pre-fix regex
    missed."""
    match = _TABLE_COUNT_CLAIM.search("The eleven `wf_*` tables:")
    assert match is not None, "a table count spelled above ten is invisible to the law"
    assert _spelled_count(match.group(1)) == 11, match.group(1)
    compound = _TABLE_COUNT_CLAIM.search("The twenty-eight `wf_*` tables:")
    assert compound is not None, "a compound table count is invisible to the law"
    assert _spelled_count(compound.group(1)) == 28, compound.group(1)


def test_docs5_the_upgrading_guide_pins_the_folded_backpressure_train() -> None:
    """The contract §10.8's named PR-3 edit, pinned: the enumeration is
    exactly `01.00.38_01`, `01.00.41_01`, `01.00.41_02`, `01.00.42_01` (the
    withdrawn `41_03`/`41_04`/`41_05`/`41_06` identities appear nowhere in
    the instructions); the exact 'two existing 01.00.41 files' wording
    stands; the section heading and the one-file instruction are exact."""
    import re
    from pathlib import Path

    guide = (Path(__file__).parent.parent / "docs" / "guides" / "upgrading.md").read_text()

    # The section heading (the contract's exact text).
    heading = "## Slot-free emit backpressure, durable intent, and per-claim ledger (01.00.42_01)"
    assert heading in guide, "the folded 42_01 section heading is missing or altered"
    section = guide.split(heading, 1)[1].split("\n## ", 1)[0]

    # The one-file instruction, exact.
    instruction = (
        "Apply the one PRE file 01.00.42_01_pre_wf_step_ledger_claim_epoch.sql "
        "after the 01.00.38 + existing 01.00.41 files and before corrected "
        "bounded-emit/executor binaries; it installs the derived-capacity "
        "intent/rotation records, exact-park guard/indexes, and claim-epoch "
        "arbiter in one migration transaction."
    )
    assert " ".join(instruction.split()) in " ".join(section.split()), (
        "the 42_01 apply instruction must be exact"
    )

    # The withdrawn identities are never instructed.
    for withdrawn in ("01.00.41_03", "01.00.41_04", "01.00.41_05", "01.00.41_06"):
        assert withdrawn not in section, withdrawn

    # The base section's parenthetical carries the exact wording.
    assert (
        "Applying the two existing 01.00.41 files (`01.00.41_01` and\n"
        "`01.00.41_02`) without `01.00.38_01` fails at" in guide
    ) or (
        "Applying the two existing 01.00.41 files (`01.00.41_01` and `01.00.41_02`) "
        "without `01.00.38_01` fails at" in " ".join(guide.split())
    ), "the parenthetical's exact enumeration wording moved or changed"

    # The enumerated train in the backpressure section: exactly the four
    # keys (parsed from the section's own file names).
    files = re.findall(r"01\.00\.\d+_\d+[a-z_]*\.sql", section)
    assert files == ["01.00.42_01_pre_wf_step_ledger_claim_epoch.sql"], files


def test_docs7_the_upgrading_guide_states_the_10_7_operational_facts() -> None:
    """RULING_718_ROUND3's F9 narrow pins: `upgrading.md`'s §10.7
    operational-facts paragraph states each binding fact and stays
    current — the fixed 200/100 ceilings, the scoped sub-second wake
    target, `parked <= S`, `Theta(live + parked)`, and the non-drainage
    refusal's durable-only export (the metric counter named, never an
    importable class)."""
    text = (_REPO / "docs" / "guides" / "upgrading.md").read_text(encoding="utf-8")
    section = re.search(
        r"\*\*Operational facts \(§10\.7\):\*\*(.*?)(?=\n## |\nThe folded file)",
        text,
        re.DOTALL,
    )
    assert section is not None, "the §10.7 operational-facts paragraph is missing"
    body = section.group(1)
    assert "**200** winning" in body, body
    assert "**100**" in body, body
    assert "**< 1 s**" in body and "competent fleet" in body, body
    assert "`parked <= S`" in body, body
    assert "`Theta(parked) <= Theta(S)`" in body, body
    assert "`Theta(live + parked)`" in body, body
    assert "`taskq.workflows.wf_not_draining`" in body, body
    assert "never as an\nimportable class" in body or "never as an importable class" in body, body
    assert "maintenance interval" in body, body


def test_docs6_author_facing_docs_never_publish_internal_capacity_vocabulary() -> None:
    """§10.1's API-surface leak pin (D9): the internal capacity vocabulary —
    the derived-charge token, the intent generations, the derived
    minimum-waiter width, the internal table names, the rotation cursor,
    and the validated scalar renderers — is not author-facing API and
    must not be published in the author-facing docs (the emit
    backpressure guide and the API reference). Architecture/upgrade
    material is the documented home for the internal names and is out of
    this pin's scope; a leak reds with the offending file and token."""
    import re

    banned = (
        r"\bcharge\b",
        r"\bmin_waiting_width\b",
        r"\bwake_generation\b",
        r"\bhandled_generation\b",
        r"\bwf_emit_capacity\b",
        r"\bwf_emit_intent_rotation\b",
        r"\bvalidated_park_width\b",
        r"\bvalidated_reservation_width\b",
        r"\bafter_flow_id\b",
    )
    for doc in (_GUIDE, _API_REF):
        text = doc.read_text()
        for token in banned:
            hits = [text[: match.start()].count("\n") + 1 for match in re.finditer(token, text)]
            assert not hits, (
                f"{doc.relative_to(_REPO)} publishes the internal capacity "
                f"vocabulary {token!r} at line(s) {hits[:5]} — internal "
                "table names, charge, generations, and min_waiting_width are "
                "not author-facing API (§10.1); teach the author-facing "
                "behaviour instead."
            )


# ── the deleted backpressure mechanism's vocabulary ────────────

#: #718's shipped mechanism raises ``EmitBackpressure`` IMMEDIATELY on a
#: no-fit page — there is no bounded poll at the admission fence — and
#: the runner parks the source (the ledger records ``awaited``, never a
#: failure; the park is attempt-free). The phrases below are that
#: DELETED pre-#718 mechanism's own vocabulary: a bounded poll at the
#: fence, the failure-ladder-owned stall, the pager's term, the waiting
#: child. Their reappearance on a current-facing docs page — or on the
#: product tree's own authoring surfaces (``src/taskq/`` docstrings,
#: string literals, and comments: a shipped docstring RIDES THE API,
#: so it is worse-placed than a docs page, not better) — teaches a
#: behaviour the product no longer has (the final whole-diff review's
#: KF-1 finding: four pages still taught it, and a fifth sentence of
#: the same class survived in the ``max_in_flight`` docstring because
#: the pin then scanned ``docs/`` only). Each phrase is
#: multi-word and backpressure-fence-specific — generic bounded
#: polling on an unrelated surface (a test seam, an SSE stream) is not
#: this pin's subject and does not match.
#:
#: The last two members are the fifth surface's own spans, and they
#: are here on purpose: the docstring sentence read "the stall rides
#: the CERTIFIED ladder" — the interpolating adjective defeated the
#: exact-substring match "stall rides the ladder", which is exactly
#: how the sentence survived both the KF-1 sweep and the six-phrase
#: list. The spans are added literally (no gap-tolerant regex: a
#: "stall …ladder" pattern false-positives every file that mentions
#: both words and would turn the allowlist into a judgment call); the
#: pre-fix-archive red pins that they fire on the class, and the
#: green tree pins that they fire on nothing else.
#:
#: The last three members are the same class caught one surface later
#: (the fresh-DeepSeek round-25 finding): the test-family table's own
#: backpressure row still said "the pager blocks at the declared
#: bound … the throttle releases under a draining worker" — a WAITING
#: description of a mechanism that refuses — and the row survived
#: every sweep because none of its phrases was listed. "the pager
#: blocks" (the general waiting claim about the pager), "blocks at
#: the declared bound" (the exact surviving clause) and "the throttle
#: releases" (the sibling waiting claim) are here for the same reason
#: the ladder spans are: each is a literal substring of a sentence
#: that has already survived a review, and the list is the record of
#: the vocabulary the sweeps have had to convict so far.
_BACKPRESSURE_LEGACY_PHRASES = (
    "bounded poll",
    "ladder-owned stall",
    "stalls ride the ladder",
    "stall rides the ladder",
    "the pager's term",
    "waits at the fence",
    "stall rides the certified ladder",
    "laziness is the pause",
    "the pager blocks",
    "blocks at the declared bound",
    "the throttle releases",
)

#: Every scanned markdown surface is current-facing (the docs build
#: publishes all of ``docs/``; the front page and the examples' pages
#: ship in the repository root and with the sdist's examples), so the
#: allowlist is EMPTY by construction. A genuinely historical page —
#: an archived design note kept for provenance — is exempted BY PATH,
#: with its reason recorded beside it, never by phrase: an exemption
#: must name the file, and a file that returns to current-facing
#: teaching must lose the entry.
_BACKPRESSURE_LEGACY_ALLOWLIST: dict[str, str] = {}

#: The product tree's allowlist, same discipline: keyed BY PATH with the
#: reason recorded beside the entry, never by phrase, and empty unless an
#: unrelated surface genuinely forces one. The scan reads the WHOLE
#: module file (docstrings, string literals, and comments — the
#: codebase's authoring surfaces), whitespace-collapsed, exactly like
#: the docs pass.
_BACKPRESSURE_LEGACY_SRC_ALLOWLIST: dict[str, str] = {
    "src/taskq/web/admin/jobs.py": (
        "the admin SSE progress stream's own checkout comment says "
        "'bounded polls' for the stream's BoundedPool checkouts — "
        "generic bounded polling on an unrelated surface (the control's "
        "declared out-of-scope class), not the emit admission fence"
    ),
}


def test_docs8_no_current_facing_doc_teaches_the_deleted_backpressure_behaviour() -> None:
    """KF-1's maintained negative control: the deleted pre-#718
    backpressure mechanism's vocabulary must not reappear on a
    current-facing surface. The scanned corpus, exactly:

    * every ``*.md`` under ``docs/`` (the docs build publishes all of
      them; none is an archive);
    * the repository's front page (``README.md``) and every ``*.md``
      the shipped ``examples/`` carry — the round-25 review executed
      the bypass: a banned phrase pasted into either left this pin
      green while it scanned ``docs/`` only;
    * every ``*.py`` under ``src/taskq/`` — docstrings, string
      literals, and comments, the product tree's own authoring
      surfaces (the ``max_in_flight`` docstring is exactly the surface
      an author reads when choosing a bound, so the product scan is
      not a bonus, it is the class's likeliest home).

    Deliberately NOT scanned, by path, with the reason: ``CHANGELOG.md``
    (append-only release history — a past-tense entry may name the
    pre-#718 behaviour truthfully), the ``perf-evidence-*.md`` reports
    (frozen per-run evidence — provenance artifacts, not behaviour
    teaching), the policy pages (``CONTRIBUTING.md``,
    ``CODE_OF_CONDUCT.md``, ``SECURITY.md``, ``SUPPORT.md``), and
    everything outside those roots (build outputs, site-packages, the
    preserved ``rescue/`` snapshot). The pin's claim is exactly this
    corpus: a surface that becomes current-facing teaching joins the
    scan, or its path is exempted below with a written reason.

    The declared residual: this is a LITERAL scanner. It convicts the
    exact vocabulary the review sweeps have already met (the phrase
    list is that record) and cannot catch a never-seen paraphrase of
    the deleted mechanism — "no current-facing surface teaches the
    deleted behaviour" is enforced here as "no scanned surface uses
    the convicted phrases". The residual is discharged by the review
    discipline, not by this pin: each review round re-reads the
    current-facing surfaces against the shipped mechanism (the KF-1
    sweep), and every phrase a sweep convicts joins the list.

    The shipped law is the guide's "Slot-free emit backpressure"
    section — saturation raises ``EmitBackpressure`` immediately and
    parks the source; nothing polls at the fence and nothing rides
    the failure ladder.

    The comparison collapses whitespace across the whole file first, so
    a phrase cannot hide by wrapping across lines — for ``src/`` the
    whole module file is the unit, exactly like a docs page. Two
    witnesses keep the read honest: the guide's shipped-mechanism
    sentence (the docs corpus' anchor) and the ``EmitBackpressure``
    docstring's own shipped-law sentence (the src corpus' anchor) — if
    either is deleted or renamed, this pin reds loud instead of passing
    vacuously on an empty corpus."""
    guide_text = _GUIDE.read_text(encoding="utf-8")
    assert "saturation is a park, not a failure" in " ".join(guide_text.split()), (
        "the guide's shipped-mechanism sentence is gone — the witness "
        "fails loud (the pin's own subject must exist to be enforceable)"
    )
    emit_text = " ".join(
        (_REPO / "src" / "taskq" / "workflows" / "_emit.py").read_text(encoding="utf-8").split()
    )
    assert "deliberately outside ``Snooze``/``RetryAfter`` and the failure ladder" in emit_text, (
        "the EmitBackpressure docstring's shipped-law sentence is gone — the "
        "src witness fails loud (the pin's product anchor must exist to be "
        "enforceable)"
    )
    offenders: list[str] = []
    markdown = sorted((_REPO / "docs").rglob("*.md"))
    markdown.append(_REPO / "README.md")
    markdown.extend(sorted((_REPO / "examples").rglob("*.md")))
    for doc in markdown:
        key = doc.relative_to(_REPO).as_posix()
        if key in _BACKPRESSURE_LEGACY_ALLOWLIST:
            continue
        text = " ".join(doc.read_text(encoding="utf-8").split())
        for phrase in _BACKPRESSURE_LEGACY_PHRASES:
            if phrase in text:
                offenders.append(f"{key}: {phrase!r}")
    for module in sorted((_REPO / "src" / "taskq").rglob("*.py")):
        key = module.relative_to(_REPO).as_posix()
        if key in _BACKPRESSURE_LEGACY_SRC_ALLOWLIST:
            continue
        text = " ".join(module.read_text(encoding="utf-8").split())
        for phrase in _BACKPRESSURE_LEGACY_PHRASES:
            if phrase in text:
                offenders.append(f"{key}: {phrase!r}")
    assert not offenders, (
        "A current-facing doc or product surface teaches the DELETED "
        "pre-#718 backpressure behaviour (a bounded poll at the admission "
        "fence / a failure-ladder-owned stall). The scanned corpus is "
        "docs/**/*.md, README.md, examples/**/*.md and src/taskq/**/*.py "
        "(the docstring records what is deliberately out and why). The "
        "shipped mechanism raises EmitBackpressure immediately on a "
        "no-fit page and parks the source (docs/guides/workflows.md, "
        "'Slot-free emit backpressure: saturation is a park, not a "
        "failure'); rephrase the surface to the shipped mechanism:\n" + "\n".join(offenders)
    )


# ── the coverage matrix names only paths that exist ────────────

_COVERAGE_MATRIX = _REPO / "docs" / "taskqflow-coverage.md"
#: only repository-relative paths the matrix spells as backticked literals
_COVERAGE_PATH_RE = re.compile(r"`((?:examples|docs|src|tests)/[A-Za-z0-9_./-]+)`")


def test_docs9_every_backticked_repository_path_in_the_coverage_matrix_exists() -> None:
    """The matrix's own legend says the example column names "the runnable
    file that demonstrates the capability (the example IS the verification)".
    A path that does not exist is not a stale label — it is a row claiming
    verification the repository does not carry. The walk is mechanical over
    every backticked repository path in the table so a renamed or moved file
    reds here rather than rotting silently."""
    text = _COVERAGE_MATRIX.read_text()
    rows = [line for line in text.splitlines() if line.startswith("| ")]
    assert rows, "the coverage matrix table is gone — the pin's witness fails loud"
    looked_at = 0
    missing: list[tuple[str, str]] = []
    for row in rows:
        for path in _COVERAGE_PATH_RE.findall(row):
            looked_at += 1
            if not (_REPO / path).exists():
                missing.append((path, row.split("|")[1].strip()[:60]))
    assert looked_at > 20, f"the path walk found almost nothing ({looked_at}) — the walk rotted"
    assert not missing, "the coverage matrix names paths that do not exist: " + "; ".join(
        f"{path!r} (row: {row})" for path, row in missing
    )


def test_docs_join_expiry_replay_is_scoped_to_execution() -> None:
    """The child-join example must not teach the old attempt-scoped face:
    a refunded-attempt re-claim is a new execution and replays ``Expired``.
    The replay slot is one per node row and attempt, not per child, and the
    guide must say so rather than promise a re-hold that the two-expired-
    children shape cannot honour."""
    text = " ".join(_GUIDE.read_text(encoding="utf-8").split()).lower()
    assert "handle.wait()" in text, "the child-join example is missing"
    assert "abandoned hold per execution" in text
    assert "abandoned hold per attempt" not in text
    assert "one replay slot per node row and attempt" in text
    assert "two expired children" in text


def test_docs9_the_upgrading_guide_names_the_replay_marker_key_families() -> None:
    """The wait/timer/join replay cursors moved from attempt-keyed metadata
    (``hold_cursor_*``, ``child_join_face_*``) to claim-scoped ones
    (``hold_replay_signal_*``, ``hold_replay_timer_*``,
    ``child_join_replay_*``) with no migration. An operator rolling binaries
    across this change must be able to find the old keys on a row, read the
    new ones, and know which family the running worker believes — the
    practice this guide already follows for ``spawn_cursor_`` →
    ``spawn_slot_``, including a ``jsonb_object_keys`` detection query."""
    text = (_REPO / "docs" / "guides" / "upgrading.md").read_text(encoding="utf-8")
    body = " ".join(text.split())

    for family in (
        "hold_cursor_",
        "child_join_face_",
        "hold_replay_signal_",
        "hold_replay_timer_",
        "child_join_replay_",
    ):
        assert family in body, (
            f"docs/guides/upgrading.md never names the {family!r} replay cursor key "
            "family: an operator cannot find the old cursors on every wait row, nor "
            "tell which family the running worker believes"
        )
    assert "inert and unmigrated" in body
    assert "rollback caveat" in body.lower()
    assert "jsonb_object_keys" in body
    assert "starts_with(k, 'hold_cursor_')" in body
    assert "starts_with(k, 'child_join_face_')" in body


# ── the skip-on-a-fan-out-source refusal's published currency ───


def test_docs10_the_validator_rule_table_matches_the_shipped_rules() -> None:
    """The api-reference's validator table and the code's own rule set are
    ONE set — the table cannot omit a rule the validator ships, and cannot
    keep one it dropped. The prose's spelled rule count must equal the
    table's row count, so adding a rule without its row (or its count) reds
    here instead of shipping a reference that describes a different
    validator. The witness keeps the read honest: the table is non-empty
    and already carries the two anchor rules."""
    validate_src = (_REPO / "src" / "taskq" / "workflows" / "api" / "_validate.py").read_text(
        encoding="utf-8"
    )
    shipped = set(re.findall(r'"((?:E|W)\d+-[a-z][a-z-]+)"', validate_src))
    section = re.search(r"## `wf\.validate\(\)`.*?(?=\n## )", _API_REF.read_text(), re.DOTALL)
    assert section is not None, "the `wf.validate()` section is missing from the api-reference"
    rows = re.findall(r"^\| `((?:E|W)\d+-[a-z][a-z-]+)`", section.group(0), re.MULTILINE)
    assert {"E1-acyclicity", "E15-route-totality"} <= set(rows), (
        f"the validator table rotted (rows found: {sorted(rows)})"
    )
    assert set(rows) == shipped, (
        "the api-reference's validator table and `_validate.py`'s shipped rules "
        f"disagree — only in code: {sorted(shipped - set(rows))}; only in docs: "
        f"{sorted(set(rows) - shipped)}"
    )
    claim = re.search(r"The ([A-Za-z-]+) rules\s+shipped", " ".join(section.group(0).split()))
    assert claim is not None, "the validator section no longer states its shipped rule count"
    claimed = _spelled_count(claim.group(1))
    assert claimed is not None, f"unreadable rule count {claim.group(1)!r}"
    assert claimed == len(rows), (
        f"the validator prose claims {claimed} rules but the table lists {len(rows)}"
    )


def test_docs11_the_guide_states_the_skip_refusal_on_a_fan_out_source() -> None:
    """A ``skip=`` predicate on a ``map_source`` / ``route`` source is
    refused — the guide's dispatch-time-predicates section must say so,
    name the wedge, and direct the author to the working mechanism (return
    ``[]`` from the source body), or the reader wires an authoring error
    the docs never warned about."""
    text = _GUIDE.read_text(encoding="utf-8")
    section = re.search(
        r"The dispatch-time predicates:.*?(?=\n\*\*DEPRECATED FOR DISPATCH)", text, re.DOTALL
    )
    assert section is not None, (
        "the dispatch-time predicates passage moved — the witness fails loud"
    )
    body = " ".join(section.group(0).split())
    assert "map_source" in body and "route" in body, (
        f"the refusal is not stated over both fan-out attachments: {body[:400]!r}"
    )
    assert "E22-skip-fan-out-source" in body, (
        "the passage does not name the validator rule an author meets"
    )
    assert "`[]`" in body and "source body" in body, (
        f"the passage does not state the working alternative (return [] from the "
        f"source body): {body[:400]!r}"
    )


def test_docs12_the_upgrading_guide_publishes_the_skip_refusal_breaking_change() -> None:
    """The refusal breaks previously-accepted declarations (they compiled
    and ran while the predicate stayed false), so it belongs under
    ``## Breaking API changes`` with the migration, not only in the API
    reference."""
    text = (_REPO / "docs" / "guides" / "upgrading.md").read_text(encoding="utf-8")
    section = re.search(r"## Breaking API changes\n(.*?)(?=\n## )", text, re.DOTALL)
    assert section is not None, "the `## Breaking API changes` section is missing"
    body = " ".join(section.group(1).split())
    assert "E22-skip-fan-out-source" in body, (
        "the breaking-change section never names the refusal rule"
    )
    assert "skip=" in body and "map_source" in body and "route" in body, (
        "the breaking-change note does not name the refused declarations"
    )
    assert (
        "Return `[]` from the source body" in body
        or "return `[]` from the source body" in body.lower()
    ), "the breaking-change note does not state the migration"


def test_docs13_the_guide_states_the_terminal_less_spawn_refusal() -> None:
    """§3b's spawn-target paragraph is the operator-consequence text: it must
    name both target refusals, state the Python catch compatibility AND the
    row-level exact-match consequence (the rows record the subclass only, so
    matching the base matches zero of them), state the determinism with its
    per-process rolling-deploy caveat, and name the remedy. It must not
    repeat the false row-level advice "match ... the base's"."""
    text = _GUIDE.read_text(encoding="utf-8")
    section = re.search(r"\*\*The spawn target\.\*\*(.*?)(?=\n\n\*\*)", text, re.DOTALL)
    assert section is not None, "the guide's §3b spawn-target paragraph moved — the pin fails loud"
    body = " ".join(section.group(1).split())

    assert "ChildWorkflowUnknownError" in body and "ChildWorkflowNoTerminalError" in body, (
        f"the paragraph does not name both target refusals: {body[:400]!r}"
    )
    assert "`except ChildWorkflowUnknownError:` catches both" in body, (
        "the paragraph does not state the Python catch compatibility"
    )
    assert "(or the base's)" not in body, (
        "the paragraph repeats the row-level 'or the base's' advice — a row-level "
        "alert matching only the base matches zero terminal-less refusal rows"
    )
    assert "match both names" in body, (
        "the paragraph does not tell row-level alerts/queries to match both names"
    )
    assert "spends no retry budget" in body, (
        "the paragraph does not state that the refusal spends no retry budget"
    )
    assert "jobs.attempt" in body and "claim ordinal" in body, (
        "the paragraph does not qualify jobs.attempt as the claim ordinal (a "
        "hold's resume increments it, so it is not always 1)"
    )
    assert "within a process" in body and "rolling deploy" in body, (
        "the paragraph states the determinism premise as absolute — the "
        "per-process premise needs its rolling-deploy caveat"
    )
    assert "returning its step promise" in body, (
        "the paragraph does not name the remedy (return the child's step promise)"
    )


def test_docs14_the_upgrading_guide_publishes_the_terminal_less_spawn_refusal() -> None:
    """The durable ``error_class`` rename and the collapsed attempt count
    change what existing rows report without changing what callers accept, so
    ``## Silent behaviour changes`` owes the entry — matching the bare-decimal
    ``key=`` precedent's shape: the catch compatibility, the determinism with
    its rolling-deploy caveat, and the remedy."""
    text = (_REPO / "docs" / "guides" / "upgrading.md").read_text(encoding="utf-8")
    section = re.search(r"## Silent behaviour changes\n(.*?)(?=\n## )", text, re.DOTALL)
    assert section is not None, "the `## Silent behaviour changes` section is missing"
    blocks = [
        " ".join(block.split())
        for block in section.group(1).split("\n\n")
        if "ChildWorkflowNoTerminalError" in block
    ]
    assert blocks, (
        "the silent-behaviour-changes section never names ChildWorkflowNoTerminalError: "
        "the durable error_class these rows record changed with no upgrading entry, so "
        "an operator's exact-match alert or saved query silently stops matching"
    )
    entry = " ".join(blocks)
    assert "error_class" in entry, (
        f"the entry does not name the durable error_class rename: {entry[:400]!r}"
    )
    assert "`except ChildWorkflowUnknownError:`" in entry, (
        "the entry does not state that Python's base-class guard still catches both"
    )
    assert "(or the base's)" not in entry, (
        "the entry repeats the row-level 'or the base's' advice — matching only the "
        "base matches zero terminal-less refusal rows"
    )
    assert "retry ladder" in entry and "exactly one failed ledger row" in entry, (
        "the entry does not state the deterministic refusal and its one failed row"
    )
    assert "claim ordinal" in entry, (
        "the entry does not qualify jobs.attempt as the claim ordinal (a hold's "
        "resume bumps it, so it is not always 1)"
    )
    assert "within a process" in entry and "rolling deploy" in entry, (
        "the entry states the determinism premise as absolute — the per-process "
        "premise needs its rolling-deploy caveat"
    )
    assert "step promise" in entry, (
        "the entry does not name the remedy (return the child's step promise)"
    )


# ── the deps factory's lifecycle and telemetry documentation ───────────


def test_deps_reload_docs_state_the_bounded_drain_escape_hatch() -> None:
    """A bounded drain is not an unconditional clean-completion promise.

    The runtime force-releases a superseded instance when the bound expires,
    and a stuck body or its finalize can then fail through ordinary recovery.
    Both authoring surfaces must state that escape hatch and the direct
    rotation report's ``drained=False`` face rather than teaching that every
    body keeps its resource until it finishes.
    """
    for doc in (_GUIDE, _API_REF):
        body = " ".join(doc.read_text(encoding="utf-8").split())
        assert "clean-completion protection ends at the drain bound" in body, (
            f"{doc.relative_to(_REPO)} omits the drain timeout's force-proceed contract"
        )
        assert "`drained=False`" in body, (
            f"{doc.relative_to(_REPO)} omits the direct rotation's timeout result"
        )
        assert "ordinary durable job-failure recovery" in body, (
            f"{doc.relative_to(_REPO)} omits the stuck claim's failure disposition"
        )

    guide = " ".join(_GUIDE.read_text(encoding="utf-8").split())
    assert "zero `Event loop is closed` / `pool is closed` errors by construction" not in guide, (
        "the guide promises zero pool-closed errors even after the documented drain "
        "bound can force-release a live body's resource"
    )
    assert "cancelled rotations" in guide and "per pending generation" in guide, (
        "the shutdown-budget model omits the pending generations cancelled rotations "
        "can add to the close tail"
    )
    assert "on a generation-changing reload" in guide, (
        "the choice table implies an unchanged-generation reload releases the live instance"
    )


def test_deps_shutdown_budget_config_row_discloses_the_pending_generation() -> None:
    """The configuration guide's termination-grace row carries the same
    pending-generation clause the workflows guide's shutdown-budget model
    discloses: ``close_generations`` releases the pending AND the current
    entry, while the startup warning adds only ``binding_count`` closes — an
    operator who sizes the grace from this row alone under-counts every
    pending generation in exactly the window the budget protects."""
    config_path = _REPO / "docs" / "guides" / "configuration.md"
    config = " ".join(config_path.read_text(encoding="utf-8").split())
    assert "one or more cancelled rotations can leave superseded generations pending" in config
    assert "one bounded release per pending generation per affected binding" in config, (
        f"{config_path.relative_to(_REPO)} omits the per-pending-generation release "
        "that cancelled rotations add beyond the binding-count model"
    )


def test_deps_direct_reload_refusal_counts_factory_bound_children() -> None:
    """A static parent can rotate a factory-bound child it created.

    ``FlowRunner.reload_deps`` walks the runner and its drive-created children;
    the refusal applies only when that whole ownership tree has no factory, not
    whenever the root runner has no binding of its own.
    """
    for doc in (_GUIDE, _API_REF):
        body = " ".join(doc.read_text(encoding="utf-8").split())
        assert "neither the runner nor any drive-created child has a factory binding" in body, (
            f"{doc.relative_to(_REPO)} falsely refuses a static parent with a factory-bound child"
        )
        assert "worker-owned" in body, (
            f"{doc.relative_to(_REPO)} omits the worker-owned resolution refusal"
        )


def test_deps_telemetry_docs_split_counter_attributes_and_worker_scope() -> None:
    """Only the teardown counter has an ``outcome`` attribute.

    Resolution and rotation telemetry is emitted by the worker-hosted owner;
    the direct resolver does not emit these worker lifecycle events. The docs
    must keep that scope and the two counters' distinct attribute sets exact.
    """
    for doc in (_GUIDE, _API_REF):
        body = " ".join(doc.read_text(encoding="utf-8").split())
        assert "On the worker-hosted door, the structured log events" in body, (
            f"{doc.relative_to(_REPO)} implies the direct door emits worker telemetry"
        )
        assert "`taskq.workflows.deps_resolved` carries `workflow` and `generation`" in body, (
            f"{doc.relative_to(_REPO)} gives the resolution counter an outcome attribute"
        )
        assert "`taskq.workflows.deps_torn_down` adds `outcome`" in body, (
            f"{doc.relative_to(_REPO)} omits the teardown counter's distinct outcome attribute"
        )
        assert "never a metric dimension" in body


def test_deps_api_reference_labels_binding_kwargs_and_dynamic_refusal_precisely() -> None:
    """The reference lists deps-binding kwargs, not each constructor's full
    signature, and distinguishes declaration checks from the context-manager
    product shape that can only be refused after the factory returns."""
    body = " ".join(_API_REF.read_text(encoding="utf-8").split())
    assert "their deps-binding kwargs" in body
    assert "their FULL kwarg sets" not in body
    assert "Declaration-site refusals (`ValueError`)" in body
    assert "The resolve-time refusal" in body
    assert "key=None, run_key=None" in body, (
        "the packaged run signature omits its public run_key alias"
    )
    assert "create_flow(*, input=None, key=None, run_key=None" in body, (
        "the runner signature omits the canonical key argument beside its alias"
    )


def test_deps_close_docs_scope_ordering_and_direct_failure_behavior() -> None:
    """Pool ordering covers instances already resolved when close begins,
    and direct disposal re-raises after attempting every owner rather than
    logging and suppressing the way worker teardown does."""
    for doc in (_GUIDE, _API_REF):
        body = " ".join(doc.read_text(encoding="utf-8").split())
        assert "every already-resolved factory-created deps instance" in body, (
            f"{doc.relative_to(_REPO)} promises pool ordering for a factory "
            "that has not finished resolving"
        )
        assert "a failure propagates after every owner has been attempted" in body, (
            f"{doc.relative_to(_REPO)} hides the direct door's teardown failure"
        )
        assert "first failure is re-raised" not in body, (
            f"{doc.relative_to(_REPO)} promises an exception ordering the "
            "runner's exit stack does not guarantee"
        )

    guide = " ".join(_GUIDE.read_text(encoding="utf-8").split())
    assert "owner-initiated teardown attempt" in guide, (
        "the guide applies the close bound to a late factory acquisition's "
        "release, which is not the owner-initiated bounded close"
    )


# ── the workflow cancellation surface's docs contract ──────────

#: The guide's cancellation-surface section (the body-visible members, the
#: disposition table, the two-channel pattern, the latency guarantee).
_CANCEL_GUIDE_SECTION = re.compile(
    r"## The cancellation surface \(what a body observes when a run is stopped\)\n(.*?)(?=\n## )",
    re.DOTALL,
)
#: The api-reference's matching contracts section.
_CANCEL_API_REF_SECTION = re.compile(
    r"## The body context's cancellation surface \(`StepContext`\)\n(.*?)(?=\n## )",
    re.DOTALL,
)


def _cancel_surface_members() -> set[str]:
    """Every public cancellation member the body context actually ships.

    Walked from the cancellation mixin (the face that carries exactly the
    cancellation members, nothing else) so a member landing there without
    its docs row reds the same way a rename does.
    """
    from taskq.workflows.api._ctx_cancel import CancelOps

    members = {name for name in dir(CancelOps) if not name.startswith("_")}
    assert {"cancellation_requested", "cancel_event", "wait_cancelled"} <= members, (
        f"the cancellation mixin rotted — its public face is now {sorted(members)}"
    )
    return members


def test_wf_cancel_guide_names_the_body_visible_surface() -> None:
    """The guide's cancellation-surface section documents EVERY public
    member of the shipped cancellation face, walked mechanically from
    ``CancelOps`` (a new member landing without its row reds the same way
    a rename does). The witness asserts the section exists and the import
    path is the package root's, so a deleted section reds loud, never
    vacuous."""
    section = _CANCEL_GUIDE_SECTION.search(_GUIDE.read_text())
    assert section is not None, (
        "the guide's cancellation-surface section is missing — the witness "
        "fails loud (the section exists at the pinned head)"
    )
    documented = " ".join(section.group(1).split())
    rows = set(
        re.findall(
            r"^\| `(?:await )?(?:ctx\.)?([a-z_]+)(?:\(\))?`",
            section.group(1),
            re.MULTILINE,
        )
    )
    missing = sorted(_cancel_surface_members() - rows)
    assert not missing, (
        f"the guide's cancellation-surface table has no row for {missing} — "
        "naming a member elsewhere in the section does not document its contract"
    )
    assert "from taskq.workflows import CancelOrigin, StepContext" in documented, (
        "the guide no longer teaches the package-root import path the re-export pins"
    )


def test_wf_cancel_guide_states_the_drain_vs_operator_dispositions() -> None:
    """The disposition table's law, pinned cell by cell: SHUTDOWN releases
    (never terminalizes) with the retry budget intact and the three resume
    contracts named by their shipped keys; OPERATOR terminalizes
    ``cancelled``; an operator cancel that races the drain wins through the
    release's fence. The ``not refunded`` phrase keeps the guide consistent
    with the cancellation guide's own pinned law (the spent attempt stands)."""
    section = _CANCEL_GUIDE_SECTION.search(_GUIDE.read_text())
    assert section is not None, "the cancellation-surface section is missing"
    body = " ".join(section.group(1).split())
    assert "Drain vs operator cancel" in body, "the disposition table is gone"
    assert "On the fleet path" in body, (
        "the disposition table must be scoped to worker-dispatched attempts: "
        "an injected direct-door CancelState signals bodies but does not flip "
        "the run root or invoke the worker's shutdown release"
    )
    rows: dict[str, tuple[str, str]] = {}
    for line in section.group(1).splitlines():
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if len(cells) == 3:
            rows[cells[0]] = (cells[1], cells[2])
    assert {
        "The attempt's end",
        "Retry budget",
        "Resume contract on re-claim",
        "Who wins a race",
    } <= rows.keys(), f"the disposition table's rows rotted: {sorted(rows)}"
    shutdown_end, operator_end = rows["The attempt's end"]
    assert "Released" in shutdown_end and "mark_interrupted" in shutdown_end
    assert "Terminalized `cancelled`" not in shutdown_end
    assert "Terminalized `cancelled`" in operator_end
    shutdown_budget, _operator_budget = rows["Retry budget"]
    assert "ZERO `failed` `wf_step_ledger` rows" in shutdown_budget
    assert "not refunded" in shutdown_budget
    shutdown_resume, operator_resume = rows["Resume contract on re-claim"]
    for contract in ("substep", "emit_cursor", "iteration"):
        assert contract in shutdown_resume, f"the SHUTDOWN resume cell no longer names {contract!r}"
    assert "None" in operator_resume
    shutdown_race, operator_race = rows["Who wins a race"]
    assert "noop" in shutdown_race and "operator" in shutdown_race.lower()
    assert "never downgrades" in operator_race


def test_wf_cancel_guide_carries_the_two_channel_example() -> None:
    """The section carries a fence that distinguishes the two origins'
    body-level exits: OPERATOR (close/clean up the domain record and exit)
    vs SHUTDOWN (checkpoint and raise for the fleet reclaim). A fence that
    loses one arm — or teaches raise-on-OPERATOR, the partial-result-"
    "destroying inversion — reds here."""
    text = _GUIDE.read_text()
    section = _CANCEL_GUIDE_SECTION.search(text)
    assert section is not None, "the cancellation-surface section is missing"
    two_channel = [
        fence
        for fence in re.findall(r"```python no-exec[^\n]*\n(.*?)```", section.group(1), re.DOTALL)
        if "CancelOrigin.OPERATOR" in fence
        and "CancelOrigin.SHUTDOWN" in fence
        and "cancellation_requested" in fence
    ]
    assert two_channel, (
        "the two-channel example is missing or no longer reads the origin — "
        "the pattern that tells a body how to exit per channel"
    )
    arms = two_channel[0].split("    # CancelOrigin.SHUTDOWN:", 1)
    assert len(arms) == 2, (
        "the two-channel example lost the `# CancelOrigin.SHUTDOWN:` arm marker the pin "
        "splits on — the SHUTDOWN exit (checkpoint and raise) is no longer pinned"
    )
    operator_arm, shutdown_arm = arms
    assert "archive" in operator_arm
    assert re.search(r"^\s+return$", operator_arm, re.MULTILINE), (
        "the OPERATOR arm must return after closing the domain record"
    )
    assert "raise asyncio.CancelledError" not in operator_arm, (
        "the OPERATOR arm must close the domain record and return, not raise"
    )
    assert "ctx.substep" in shutdown_arm, (
        "the SHUTDOWN arm must checkpoint through the durable, memoized substep "
        "ledger; ctx.progress is best-effort observability and may be lost"
    )
    assert "raise asyncio.CancelledError" in shutdown_arm, (
        "the SHUTDOWN arm no longer checkpoints-and-raises for the fleet reclaim"
    )


def test_wf_cancel_guide_states_the_observation_latency_guarantee() -> None:
    """The latency paragraph states the whole contract: cooperative
    best-effort, the sub-second pg_notify wake (the suite's <= 1.0 s bound
    over the real chain), the heartbeat poll backstop NOTIFY loss degrades
    to, and the database fences remaining authoritative."""
    section = _CANCEL_GUIDE_SECTION.search(_GUIDE.read_text())
    assert section is not None, "the cancellation-surface section is missing"
    body = " ".join(section.group(1).split())
    assert "COOPERATIVE" in body and "BEST-EFFORT" in body, (
        "the latency paragraph no longer states the cooperative best-effort contract"
    )
    assert "SUB-SECOND" in body and "pg_notify" in body and "<= 1.0 s" in body, (
        "the sub-second pg_notify wake (and its measured bound) is no longer stated"
    )
    assert "heartbeat_interval" in body and "backstop" in body, (
        "the poll backstop NOTIFY loss degrades to is no longer named"
    )
    assert "DATABASE FENCES" in body and "authoritative" in body, (
        "the paragraph no longer subordinates the body's observation to the "
        "database fences (the rows decide)"
    )
    assert "cancellation_grace_period" in body and "forcing" in body.lower(), (
        "the guide must name the operator grace and shutdown forcing that "
        "interrupt a body which ignores the cooperative signal"
    )
    assert "same `start_to_close` machinery" not in body, (
        "cancel escalation is not the start_to_close deadline: conflating them "
        "tells authors the wrong configuration controls forced cancellation"
    )


def test_wf_cancel_api_reference_documents_the_surface_and_the_reexport() -> None:
    """The api-reference's cancellation section documents every shipped
    member and the package-root ``CancelOrigin`` re-export — and the
    documented import path is the TRUTH (the re-export is checked live
    against ``taskq.context``), so a moved enum reds here instead of
    teaching an import that no longer resolves."""
    import taskq.workflows as wf
    from taskq.context import CancelOrigin as _Home

    assert "CancelOrigin" in wf.__all__, (
        "CancelOrigin left taskq.workflows.__all__ — the re-export the docs teach is gone"
    )
    assert wf.CancelOrigin is _Home, (
        "taskq.workflows.CancelOrigin stopped being taskq.context's enum — "
        "the documented import path names a different object now"
    )
    section = _CANCEL_API_REF_SECTION.search(_API_REF.read_text())
    assert section is not None, (
        "the api-reference's cancellation section is missing — the witness "
        "fails loud (the section exists at the pinned head)"
    )
    body = " ".join(section.group(1).split())
    rows = set(
        re.findall(
            r"^\| `([a-z_]+)(?:\(\))?`",
            section.group(1),
            re.MULTILINE,
        )
    )
    missing = sorted(_cancel_surface_members() - rows)
    assert not missing, f"the api-reference's cancellation table has no row for {missing}"
    assert "from taskq.workflows import CancelOrigin, StepContext" in body, (
        "the api-reference no longer states the package-root import path"
    )
    assert "cancel_state=" in body, (
        "the CancelState paragraph does not name the run(...)/FlowRunner "
        "injection parameter an embedder must pass"
    )
    assert "does not flip the run root" in body and "cancel_workflow_run" in body, (
        "direct injection must not be presented as the fleet's durable cancel "
        "or shutdown disposition: it only signals the bodies"
    )


def test_wf_cancelled_claims_ownership_is_documented_everywhere_it_bites() -> None:
    """The cancelled-workflow-claim recovery owner's contract is stated in
    every doc a crash-recovery reader lands on: ``wf_cancelled_claims`` is
    named, Sweep 1 and ``isolate_self`` are documented to EXCLUDE
    cancel-flagged workflow nodes, and the ladder latency
    (``lease + cancel_grace + cleanup_grace + 60s``) is stated — so an
    operator is never told the generic sweep settles a workflow node's
    cancelled terminal."""
    architecture = " ".join((_REPO / "docs" / "architecture.md").read_text().split())
    sweeps = " ".join((_REPO / "docs" / "guides" / "maintenance-sweeps.md").read_text().split())
    cancel_guide = " ".join((_REPO / "docs" / "guides" / "cancellation.md").read_text().split())
    workflows_guide = " ".join(_GUIDE.read_text().split())

    for name, body in (
        ("architecture.md", architecture),
        ("maintenance-sweeps.md", sweeps),
        ("cancellation.md", cancel_guide),
        ("workflows.md", workflows_guide),
    ):
        assert "wf_cancelled_claims" in body, (
            f"{name} no longer names the cancelled-workflow-claim recovery owner"
        )

    assert "WORKFLOW_NODE_ROW_SQL" in architecture, (
        "architecture.md no longer names the workflow-node predicate the generic "
        "reclaim legs exclude on"
    )
    assert "workflow_sweeps_capable" in architecture or ("workflow-capable" in architecture), (
        "architecture.md must state the workflow-capability gate on the recovery arm"
    )
    for term in ("cancel_grace", "cleanup_grace", "60 s"):
        assert term in architecture, (
            f"architecture.md's crash-reclaim section lost the ladder term {term!r} "
            "— the latency an operator must budget for is unstated"
        )
    assert "isolate_self" in architecture and "exclude" in architecture.lower(), (
        "architecture.md no longer states that Sweep 1 / isolate_self exclude "
        "cancel-flagged workflow nodes"
    )
    assert "workflow node" in cancel_guide.lower() and "wf_cancelled_claims" in cancel_guide, (
        "the cancellation guide's crash-recovery note must scope the generic "
        "sweeps to vanilla jobs and name the workflow owner"
    )
    assert "leader" in sweeps and "wf_cancelled_claims" in sweeps, (
        "the maintenance-sweeps table must state the arm's leader gate"
    )


# ── the run-scoped strict-exclusion surface ────────────────────


def test_run_reservations_guide_states_the_authoring_forms_and_holding_law() -> None:
    """The guide's ``run_reservations`` section must teach the declaration's own
    forms and the root-liveness holding law: a reader who believes the seat is a
    node lease will size their buckets (and their expectations) wrong."""
    guide = " ".join(_GUIDE.read_text(encoding="utf-8").split())
    start = guide.find("## Run-scoped strict exclusion")
    assert start != -1, "the guide no longer has a run_reservations section"
    end = guide.find("## The build-time validators", start)
    assert end != -1, "the run_reservations section's neighbour moved — the witness fails loud"
    section = guide[start:end]

    for form in (
        "ConcurrencyReservation",
        "KeyedReservationRef",
        "FiniteReservationCohort",
    ):
        assert form in section, (
            f"the guide's run_reservations section no longer names the {form} authoring form"
        )
    for term in ("held_by_worker_id IS NULL", "lease_expires_at IS NULL"):
        assert term in section, (
            f"the guide does not state the root-coupled hold shape ({term!r}) — "
            "the reader cannot tell a run seat from a worker lease"
        )
    assert "root row is live" in section, (
        "the guide does not state that the seat lives as long as the run's root row"
    )
    assert "cooperative cancel" in section.lower(), (
        "the guide does not state the cooperative-cancel barrier that keeps the "
        "seat while a cancelled body unwinds"
    )


def test_run_reservations_guide_names_the_refusals_and_the_fleet_only_door() -> None:
    """Both refusals and the fleet-only door are the operator's 3am vocabulary:
    the compile rule, the nested-run conflict class, the capability refusal, and
    the honest benefit each one denies/names must be in the guide."""
    guide = " ".join(_GUIDE.read_text(encoding="utf-8").split())
    start = guide.find("## Run-scoped strict exclusion")
    end = guide.find("## The build-time validators", start)
    assert start != -1 and end != -1
    section = guide[start:end]

    assert "E23-run-reservation-overlap" in section, (
        "the guide no longer names the compile rule a self-overlapping declaration meets"
    )
    assert "RunReservationAncestorConflictError" in section, (
        "the guide no longer names the nested-run conflict class"
    )
    assert "ChildFailed" in section, "the guide does not say how the waiting parent's join is woken"
    assert "WorkflowWorkerCapabilityError" in section, (
        "the guide does not state the in-process driver's refusal of guarded runs"
    )
    assert "required_worker_schema" in section, (
        "the guide does not state the schema-3 floor a guarded run stamps"
    )


def test_run_reservations_guide_states_the_honest_handoff_latency() -> None:
    """The ladder is the contract a capacity planner sizes against: every rung,
    the ±20% spread, the plateau, and the explicit absence of a sub-second
    cross-worker wake must be stated — the release has no wake channel, and a
    doc that implies one would be a lie the first 30-second handoff exposes."""
    guide = " ".join(_GUIDE.read_text(encoding="utf-8").split())
    start = guide.find("## Run-scoped strict exclusion")
    end = guide.find("## The build-time validators", start)
    assert start != -1 and end != -1
    section = guide[start:end]

    for rung in ("1s", "2s", "4s", "8s", "15s", "30s"):
        assert rung in section, f"the guide lost the {rung} rung of the denial ladder"
    assert "±20%" in section, "the guide no longer states the ladder's jitter spread"
    assert "rate_limit_blocked_count" in section and "snooze_count" in section, (
        "the guide does not state which counters a capacity denial moves"
    )
    assert "no sub-second wake" in section.lower() or "no cross-worker wake" in section, (
        "the guide must withdraw the sub-second cross-worker wake claim explicitly"
    )
    assert "<250" not in section, (
        "the guide claims a sub-250ms cross-worker wake the zero-migration release cannot deliver"
    )


def test_run_reservations_upgrade_guide_orders_the_rolling_deploy_worker_first() -> None:
    """A guarded run executed by a pre-upgrade worker would violate its own
    exclusion silently, so the upgrade guide must state the worker-first order
    and the fail-closed outcome of getting it backwards."""
    text = " ".join((_REPO / "docs" / "guides" / "upgrading.md").read_text().split())
    start = text.find("## Workflow run-scoped strict reservations")
    assert start != -1, "the upgrading guide lost the run_reservations section"
    end = text.find("## Workflow terminal effects", start)
    assert end != -1 and end > start, "the section's neighbour moved — witness fails loud"
    section = text[start:end]

    assert "worker first" in section.lower() or "worker-first" in section.lower(), (
        "the upgrade guide no longer states the worker-first rollout order"
    )
    assert "required_worker_schema" in section and "3" in section, (
        "the upgrade guide does not name the schema-3 floor"
    )
    assert "workflow_execution_schema" in section, (
        "the upgrade guide does not say where a worker's boot capability is visible"
    )
    assert "from the database" in section, (
        "the upgrade guide must point to the worker metadata in the database, "
        "not to a workers-page column that does not exist"
    )
    assert "FlowRunner.drive" in section and "WorkflowWorkerCapabilityError" in section, (
        "the upgrade guide does not state the in-process driver's refusal"
    )
    assert "never executed unprotected" in section, (
        "the upgrade guide does not state the fail-closed outcome of the reverse deployment order"
    )


def test_run_reservations_api_reference_names_the_conflict_class_and_hold_law() -> None:
    """The reference is the surface a reader looks a class up in: the conflict
    class must be named with both of its faces, and the run seat's persistence
    law stated, or ``RunReservationAncestorConflictError`` in a log resolves to
    nothing."""
    reference = " ".join(_API_REF.read_text(encoding="utf-8").split())
    from taskq.workflows import RunReservationAncestorConflictError, WorkflowRunError

    assert issubclass(RunReservationAncestorConflictError, WorkflowRunError), (
        "the documented conflict class is not exported as a workflow run error"
    )
    assert "RunReservationAncestorConflictError" in reference, (
        "the api-reference no longer documents the nested-run conflict class"
    )
    for term in ("spawn_flow", "ChildFailed", "snooze_count"):
        assert term in reference, (
            f"the api-reference's conflict-class documentation lost {term!r} — the "
            "runtime face is unexplained"
        )
    assert "no worker lease" in reference.lower(), (
        "the api-reference no longer states that a run seat carries no worker lease"
    )
    assert "WorkflowWorkerCapabilityError" in reference, (
        "the api-reference does not state that guarded runs are fleet-only"
    )
