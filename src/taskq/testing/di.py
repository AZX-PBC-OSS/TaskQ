"""Public DI test harness: resolve a registry's providers without a worker.

:func:`di_test_harness` boots the same ``PROCESS`` -> ``THREAD`` -> ``LOOP``
scope chain a worker does, opens the harness-owned ``TRANSIENT`` container on
top of it, and tears the whole stack down in LIFO order
(``TRANSIENT`` -> ``LOOP`` -> ``THREAD`` -> ``PROCESS``) on exit. A test can
then resolve a real :class:`~taskq.actor.ActorRef`'s dependency kwargs or look
up a provider by type, with no database, driver, or worker process.

The caller-registered provider graph and any supplied actor graph are validated
up front without sealing or mutating the registry
(:meth:`~taskq._di.registry.ProviderRegistry.check_valid`), so a missing
provider, dependency cycle, or scope violation fails the test at entry rather
than surfacing later as a confusing runtime error. Because the harness never
mutates the registry, it does not auto-register worker-injected built-ins
(:class:`~taskq.backend.clock.Clock`, :class:`~taskq.settings.WorkerSettings`,
``asyncpg.Pool``); tests for actors that inject those types register test
providers for them explicitly on the registry.
"""

from collections.abc import Callable, Iterable, Mapping
from contextlib import AsyncExitStack
from typing import Any, Literal, cast

from taskq._di._validate import run_validation
from taskq._di.registry import ProviderRegistry
from taskq._di.scopes import ScopeChain, open_scope_chain
from taskq._di.solver import solve_dependencies
from taskq._shield import shield_until_complete
from taskq.actor import ActorRef
from taskq.settings import WorkerSettings

__all__ = ["DITestHarness", "di_test_harness"]


def di_test_harness(
    registry: ProviderRegistry,
    *,
    actors: Mapping[str, ActorRef[Any, Any]] | Iterable[ActorRef[Any, Any]] | None = None,
    settings: WorkerSettings | None = None,
    factory_timeout: float | None = None,
) -> "DITestHarness":
    """Open a DI test harness over *registry* as an ``async with`` context.

    *actors* (a name -> ref mapping or any iterable of refs) are validated
    alongside the caller-registered provider graph at entry without mutating
    or sealing *registry*; they are otherwise not consulted, since
    :meth:`DITestHarness.resolve` accepts any ref. Worker-injected built-ins
    (``Clock``, ``WorkerSettings``, ``asyncpg.Pool``) are not auto-registered,
    so actors requiring them must have test providers registered on *registry*.
    *settings* defaults to a no-DB :class:`WorkerSettings` used only to supply
    the default *factory_timeout* (``reload_factory_timeout``), which bounds
    each factory's first-use open.
    """
    return DITestHarness(
        registry,
        actors=actors,
        settings=settings,
        factory_timeout=factory_timeout,
    )


class DITestHarness:
    """A bootstrapped scope chain plus the TRANSIENT container a test owns.

    Use it through :func:`di_test_harness`::

        async with di_test_harness(registry, actors=[send_email]) as di:
            await send_email(payload, **await di.resolve(send_email))

    Scope semantics match the worker: ``PROCESS``/``THREAD``/``LOOP``
    providers are resolved and cached once at entry, ``TRANSIENT`` providers
    are fresh per resolution, and every teardown the chain registered runs on
    exit in ``TRANSIENT`` -> ``LOOP`` -> ``THREAD`` -> ``PROCESS`` order.
    """

    def __init__(
        self,
        registry: ProviderRegistry,
        *,
        actors: Mapping[str, ActorRef[Any, Any]] | Iterable[ActorRef[Any, Any]] | None = None,
        settings: WorkerSettings | None = None,
        factory_timeout: float | None = None,
    ) -> None:
        self._registry = registry
        self._actors = _normalize_actors(actors)
        self._settings = settings
        self._factory_timeout = factory_timeout
        self._state: Literal["pending", "open", "closed"] = "pending"
        self._scope_chain: ScopeChain | None = None
        self._exit_stack: AsyncExitStack | None = None

    async def __aenter__(self) -> "DITestHarness":
        if self._state != "pending":
            raise RuntimeError("DITestHarness can only be entered once")

        effective_settings = self._settings or _no_db_worker_settings()
        factory_timeout = (
            effective_settings.reload_factory_timeout
            if self._factory_timeout is None
            else self._factory_timeout
        )
        _validate_graph(self._registry, self._actors)

        stack = AsyncExitStack()
        try:
            chain = await open_scope_chain(
                stack,
                self._registry,
                effective_settings,
                factory_timeout=factory_timeout,
            )
            transient_scope = chain.open_transient_scope(factory_timeout=factory_timeout)

            async def _close_transient_scope() -> None:
                # Hold cancellation until the active transient teardown finishes
                # so outer scopes (LOOP -> THREAD -> PROCESS) never close while
                # a transient provider's async cleanup is still running, then
                # re-raise cancellation to unwind the remaining scopes.
                if transient_scope.has_teardown_work:
                    await shield_until_complete(transient_scope.aclose())

            stack.push_async_callback(_close_transient_scope)
        except BaseException:
            self._state = "closed"
            await stack.aclose()
            raise

        self._scope_chain = chain
        self._exit_stack = stack
        self._state = "open"
        return self

    async def __aexit__(self, *exc: object) -> None:
        self._state = "closed"
        stack = self._exit_stack
        self._exit_stack = None
        if stack is not None:
            await stack.aclose()

    async def resolve(
        self,
        target: ActorRef[Any, Any] | Callable[..., Any],
        *,
        passthrough: Mapping[str, object] | None = None,
    ) -> dict[str, object]:
        """Return the DI kwargs to spread into *target*.

        For an :class:`~taskq.actor.ActorRef` the payload and context are
        supplied under the same literal keywords dispatch uses (``payload``,
        ``ctx``) and left out of the result, so a handler naming those
        parameters differently fails here for the same reason it cannot be
        dispatched. *passthrough* names further values the caller already
        supplies; those are used during resolution and also excluded. The
        result therefore contains only resolved dependencies.
        """
        chain = self._require_open_chain()
        if isinstance(target, ActorRef):
            func = target.fn
            # Why the literal payload/ctx keys: dispatch resolves an actor's
            # graph with exactly this passthrough (dispatch.py's
            # build_actor_scope + run_actor_with_di), so resolving the same way
            # keeps the harness faithful. An actor that names those parameters
            # differently fails here for the same reason it cannot be
            # dispatched, instead of the test passing where production cannot.
            supplied = dict(passthrough or {})
            supplied.setdefault("payload", None)
            supplied.setdefault("ctx", None)
        elif callable(target):
            func = target
            supplied = dict(passthrough or {})
        else:
            raise TypeError(
                f"resolve() expects an ActorRef or a callable, got {type(target).__name__}"
            )

        kwargs = await solve_dependencies(
            func=func,
            registry=self._registry,
            scope_containers=chain.containers,
            passthrough_kwargs=supplied,
        )
        for name in supplied:
            kwargs.pop(name, None)
        return kwargs

    async def get[T](self, type_: type[T]) -> T:
        """Resolve *type_* from its registered scope, caching scope-wide values.

        The static type ``T`` is preserved, and the lookup participates in the
        same caches and teardown registration as :meth:`resolve`.
        """
        chain = self._require_open_chain()
        entry = self._registry.get(type_)
        container = chain.containers[entry.scope]
        instance = await container.get_or_create(type_, entry)
        return cast(
            "T", instance
        )  # Why: the scope-container Protocol erases its generic method (the same di erasure boundary the solver works behind); the registry's ProviderEntry[T] selected this container, so the instance is a T.

    def _require_open_chain(self) -> ScopeChain:
        if self._state != "open" or self._scope_chain is None:
            raise RuntimeError(
                "DITestHarness is only usable inside its 'async with di_test_harness(...)' block"
            )
        return self._scope_chain


def _normalize_actors(actors: object) -> list[ActorRef[Any, Any]] | None:
    """Return *actors* as a list of refs, rejecting shapes that are not one.

    A bare ``str``/``bytes`` is iterable character by character, so it would
    otherwise reach the validator as a list of one-character non-refs; a bare
    :class:`ActorRef` is not iterable at all. Both are named explicitly.

    *actors* is declared as ``object`` here because this is the runtime
    boundary: the public parameter's union is what callers should pass, while
    these checks also catch the accidental shapes a type checker cannot see.
    """
    if actors is None:
        return None
    if isinstance(actors, str | bytes):
        raise TypeError(
            f"actors must be a mapping or an iterable of ActorRef, not {type(actors).__name__}"
        )
    if isinstance(actors, ActorRef):
        raise TypeError(
            "actors must be a mapping or an iterable of ActorRef, not a single ActorRef"
        )
    if isinstance(actors, Mapping):
        # Why the cast: ``object`` erasure here keeps the element check below
        # meaningful inside a generic mapping.
        candidates = list(cast("Mapping[object, object]", actors).values())
    else:
        candidates = list(cast("Iterable[object]", actors))

    refs: list[ActorRef[Any, Any]] = []
    for candidate in candidates:
        if not isinstance(candidate, ActorRef):
            raise TypeError(
                f"actors entries must be ActorRef instances, got {type(candidate).__name__}"
            )
        refs.append(cast("ActorRef[Any, Any]", candidate))
    return refs


def _validate_graph(
    registry: ProviderRegistry,
    actors: list[ActorRef[Any, Any]] | None,
) -> None:
    """Run the non-sealing validation walk over the provider and actor graph.

    ``check_valid()`` refuses a registry already sealed by ``validate()``.
    Sealing happens only on a successful full validation, so for a sealed
    registry the provider graph is already proven and only the actor graph the
    harness was handed is new; walking that (against the same provider map,
    with no provider edges to re-walk) keeps the up-front guarantee without
    touching the seal.
    """
    if registry.is_sealed:
        if actors:
            run_validation(registry.providers, [], actors)
        return
    registry.check_valid(actors=actors)


def _no_db_worker_settings() -> WorkerSettings:
    """The minimal ``WorkerSettings`` a harness needs.

    Nothing dials the DSN: the scope bootstrap only needs a settings object,
    and its ``reload_factory_timeout`` is the harness's default factory bound.
    The lease/heartbeat pair is pinned so the settings validators keep
    passing independently of the production defaults.
    """
    return WorkerSettings.load_from_dict(
        {
            "PG_DSN": "postgres://u:p@localhost:5432/db",
            "LOCK_LEASE": "60",
            "HEARTBEAT_INTERVAL": "10",
        }
    )
