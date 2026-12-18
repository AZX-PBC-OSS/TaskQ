"""The one refusal the web surfaces raise when they have no live pool.

Kept in this leaf rather than in ``taskq.web.admin._state`` because the admin
package and the standalone ``taskq.web.progress`` and ``taskq.web.runs``
routers raise and translate it: importing it from the admin package would make
the standalone routers load every admin page module (and its Jinja2
dependency) just to name an exception. A leaf importing nothing but the
standard library keeps every import graph honest.
"""

__all__ = ["AdminPoolUnavailableError"]


class AdminPoolUnavailableError(Exception):
    """A web surface has no live PostgreSQL pool to serve this request.

    Raised per request and never cached, so a host that opens or rotates its
    TaskQ client after mounting starts serving on the next request. The web
    error boundaries render it as the same ``503 postgres_unavailable`` outage
    the asyncpg connection family answers: from the page's point of view a
    closed client and a dead database are the same condition.
    """
