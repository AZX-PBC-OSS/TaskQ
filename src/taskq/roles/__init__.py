"""Least-privilege database roles, shared ownership, and verification for TaskQ.

The packaged ``apply_baseline.sql`` and ``verify_baseline.sql`` files are the
single source of truth for the grant baseline. The Python API renders them for
standalone pipelines and executes them against an :mod:`asyncpg` connection;
:mod:`taskq.cli` exposes the same surface through ``taskq roles``.
"""

from taskq.roles._config import RoleBaselineConfig
from taskq.roles._engine import (
    RoleFinding,
    RoleVerificationReport,
    apply_role_baseline,
    verify_role_baseline,
)
from taskq.roles._render import (
    render_role_baseline_sql,
    render_verify_baseline_sql,
)

__all__ = [
    "RoleBaselineConfig",
    "RoleFinding",
    "RoleVerificationReport",
    "apply_role_baseline",
    "render_role_baseline_sql",
    "render_verify_baseline_sql",
    "verify_role_baseline",
]
