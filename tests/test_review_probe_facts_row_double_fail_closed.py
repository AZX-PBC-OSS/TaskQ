"""Fail-closed guard pin: ``fetchrow`` doubles returning a canned facts row.

``tests/test_suite_hygiene.py::test_fake_connection_classes_fail_closed_on_unmatched_sql``
enforces that fake connection classes fail closed on unmatched SQL. The
pure-recorder skip applies only to command-tag ``execute`` methods, never to a
``fetchrow`` that unconditionally returns a literal facts dict (whether its
statement parameter is named ``sql`` or ``_sql``).
"""

from __future__ import annotations

import ast

from tests.test_suite_hygiene import (  # pyright: ignore[reportPrivateUsage]  # Why: pins the standing guard's own walk directly.
    _fake_conn_default_answer_sites,
)

_FACTS_ROW_DOUBLE = '''
class _FactsRowDouble:
    """Stand-in for a connection double returning a canned renewal facts row."""

    async def fetchrow(self, sql: str, *args: object) -> dict[str, object]:
        return {"renewed_count": 1, "skipped_count": 0, "skipped_min_remaining_s": None}
'''

_UNDERSCORE_SQL_FACTS_ROW_DOUBLE = '''
class _UnderscoreFactsRowDouble:
    """Stand-in for a connection double ignoring its ``_sql`` parameter."""

    async def fetchrow(self, _sql: str, *_args: object) -> dict[str, object]:
        return {"renewed_count": 1, "skipped_count": 0, "skipped_min_remaining_s": None}
'''


def test_a_row_returning_double_that_never_reads_the_statement_is_an_offender() -> None:
    """A ``fetchrow`` facts row is an answer, not a command tag.

    A double that returns a literal dict of database facts for every statement
    must be flagged by the standing fail-closed walk whether its parameter is
    named ``sql`` or ``_sql`` (unless explicitly marked ``fail-closed-exempt:``).
    """
    for source in (_FACTS_ROW_DOUBLE, _UNDERSCORE_SQL_FACTS_ROW_DOUBLE):
        sites = _fake_conn_default_answer_sites(ast.parse(source))
        assert sites, (
            "the fail-closed walk reported no offender for a double that answers "
            f"every statement with a canned facts row:\n{source}"
        )
