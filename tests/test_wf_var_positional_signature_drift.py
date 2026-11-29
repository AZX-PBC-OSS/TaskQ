"""The double-signature scanner must model a ``*args`` parameter two-sidedly.

``_NARROWER_BY_DESIGN`` once carried an entry for
``("test_wf_operator_cancel_channel.py",
"taskq.workflows.api._runner_exit.fire_cancel_notify")`` whose justification
said a var-positional's name was misread as a keyword-only parameter. That was
a scanner BUG, not a limitation: an allow-list keyed ``(file, target)`` is
blind for that target forever, so any future narrowing of the double (say
``(conn, sql)``, which would ``TypeError`` on the two extra positional binds
production passes) would be excused by the same entry.

The real signature is ``fire_cancel_notify(conn, sql, *params)``. A double
declared with the IDENTICAL parameter list can accept every call the real
function accepts, so it must not be reported as narrower — and a double that
drops the var-positional must be, which is the two-sided pin below.
"""

from __future__ import annotations

import ast

# The double in tests/test_wf_operator_cancel_channel.py replaces
# ``taskq.workflows.api._runner_exit.fire_cancel_notify``; that module re-imports
# this same object, so the scanner's resolved signature is this one's.
from taskq.backend._cancel_notify import fire_cancel_notify
from tests.test_double_signature_drift import (
    _narrower,
    _Params,
    _params_from_ast,
    _params_from_signature,
)


def _stub(source: str) -> _Params:
    node = ast.parse(source).body[0]
    assert isinstance(node, ast.AsyncFunctionDef)
    return _params_from_ast(node)


def test_a_var_positional_double_identical_to_the_real_signature_is_not_narrower() -> None:
    """The double declares exactly what the real function declares, so no
    call the real function accepts can fail on it."""
    real = _params_from_signature(fire_cancel_notify)
    assert real is not None
    identical = _stub("async def _double(conn, sql, *params): ...")
    assert not _narrower(real, identical), (
        "the scanner reports a double that declares the real signature's exact "
        f"parameter list as narrower: real names={real.names!r} "
        f"positional={real.positional} var_positional={real.accepts_var_positional}; "
        f"double names={identical.names!r} positional={identical.positional}"
    )


def test_a_double_that_drops_the_var_positional_is_reported_narrower() -> None:
    """The genuinely broken shape — the one the allow-list entry must still
    catch: production calls ``conn.execute(sql, *params)`` through the real
    function, so a two-argument double raises ``TypeError``.

    This passes today for the wrong reason: ``_narrower`` never compares
    ``real.accepts_var_positional``, so the shape is caught only because the
    real ``*params`` name is misread as keyword-only. A one-line fix to
    ``names`` alone would make it silent, which is why this case is pinned
    here: it must stay green after the two-sided repair (drop the var-arg name
    from ``names`` AND compare var-positional acceptance).
    """
    real = _params_from_signature(fire_cancel_notify)
    assert real is not None
    too_narrow = _stub("async def _double(conn, sql): ...")
    assert _narrower(real, too_narrow), (
        "a double that cannot accept the positional binds production passes is "
        "not reported as narrower — the allow-list entry for this target is "
        "silencing a real drift shape"
    )
