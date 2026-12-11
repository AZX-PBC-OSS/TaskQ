"""The meteorjson-backed JSON response type the web surfaces render through.

The public factory name :func:`orjson_response_class` is retained for backwards
compatibility; serialization runs through :func:`taskq._json.dumps`.

Shared by the client's stream helpers, the standalone progress router, and the
admin pages, because it is an HTTP concern rather than a client one: every
caller wants the same ``application/json`` contract with bodies serialised by
:func:`taskq._json.dumps`. Living in a top-level leaf keeps ``taskq.web.admin``
from importing :mod:`taskq.client._taskq` (and the worker that module builds)
just to render a response, and keeps the client out of the web layer's
dependency direction.

Starlette is imported inside the factory because it is an *optional*
dependency (the ``fastapi`` extra): a module-level import would make the client
unusable without the extra.
"""

from functools import lru_cache
from typing import TYPE_CHECKING

from taskq._json import dumps

if TYPE_CHECKING:
    from starlette.responses import JSONResponse

__all__ = ["orjson_response_class"]


@lru_cache(maxsize=1)
def orjson_response_class() -> "type[JSONResponse]":
    """Return the meteorjson-backed :class:`starlette.responses.JSONResponse`.

    Drop-in replacement for starlette's stdlib-json ``JSONResponse`` (same
    constructor, same ``application/json`` media type, byte-identical bodies
    for JSON-representable payloads): bodies are rendered through
    :func:`taskq._json.dumps` per the project's never-import-stdlib-json rule.
    Requires the ``fastapi`` extra (starlette) at call time.

    :func:`lru_cache` keeps the class a process-wide singleton so
    ``issubclass``/``isinstance`` checks and FastAPI response-model wiring see
    one type. Why not ``fastapi.responses.ORJSONResponse``: FastAPI is not (and
    must not become) a dependency of these modules; the subclass below carries
    the identical contract against starlette alone.

    Usage with :class:`TaskQ`, see the :class:`JobEvent` docstring for the full
    pattern::

        OrjsonJSONResponse = orjson_response_class()

        @app.get("/tasks/{job_id}")
        async def read_task(job_id: UUID) -> Response:
            return OrjsonJSONResponse(await tq.get_state(job_id))
    """
    from starlette.responses import JSONResponse

    class OrjsonJSONResponse(JSONResponse):
        """JSONResponse whose body is rendered by :func:`taskq._json.dumps`.

        Why the override: starlette's ``JSONResponse.render`` calls stdlib
        ``json.dumps`` internally, which violates the project rule that no
        taskq module serialises through stdlib ``json`` (module docstring of
        :mod:`taskq._json`), and lands the slowest serializer on the response
        hot path.

        Contract versus the stdlib renderer (pinned by tests): byte-identical
        bodies and the same ``application/json`` media type for every
        JSON-representable payload (orjson emits raw UTF-8 like
        ``ensure_ascii=False`` and compact separators like starlette's
        ``separators=(",", ":")``); datetimes render as ISO-8601 where stdlib
        raises ``TypeError``. One deliberate divergence: a non-finite float
        serialises to ``null`` (orjson semantics) where stdlib's
        ``allow_nan=False`` would raise, the same trade ``ORJSONResponse``
        makes.
        """

        def render(self, content: object) -> bytes:
            return dumps(content)

    return OrjsonJSONResponse
