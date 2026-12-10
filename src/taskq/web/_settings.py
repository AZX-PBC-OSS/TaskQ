"""The settings a web router factory serves from.

One resolution seam shared by every ``create_router`` under ``taskq.web``, so
the accepted forms and their refusals are decided once instead of per factory:
an embedded host may hand a router a settings object it loaded itself, a
mapping of field values, or nothing at all (the environment cascade, the
historical behaviour every factory had before settings were injectable).
"""

from collections.abc import Mapping

from taskq.settings import TaskQSettings

__all__ = ["resolve_router_settings"]


def resolve_router_settings(
    settings: TaskQSettings | Mapping[str, str | None] | None,
) -> TaskQSettings:
    """Return the :class:`TaskQSettings` a web router should serve from.

    ``None`` keeps the environment path: the ``.env`` cascade and process
    environment, validated in full by :meth:`TaskQSettings.load`, exactly as
    every router factory resolved its settings before injection existed.

    A loaded :class:`TaskQSettings` is used as given - zero ``os.environ`` or
    dotfile reads - so a host that already holds validated settings decides
    what its routers enforce through, in isolation from whatever the ambient
    environment says. An instance that never ran a load is refused: its field
    defaults carry no validated topology, so serving from it would answer the
    auth gate and schema from values nobody chose.

    A ``Mapping`` of field names to raw values overrides the environment
    cascade: :meth:`TaskQSettings.load_with_overrides` resolves the ambient
    configuration exactly as :meth:`load` would and applies the caller's
    values on top, so a field the mapping does not name keeps whatever the
    environment says. A name the model does not declare fails fast with
    ``ValueError`` rather than being silently ignored.

    Raises :class:`ValueError` for an unloaded settings instance or an
    unsupported mapping key, and :class:`TypeError` for any other type.
    """
    if settings is None:
        return TaskQSettings.load()
    if isinstance(settings, TaskQSettings):
        if not settings.is_loaded:
            raise ValueError(
                "router 'settings' must be a loaded TaskQSettings, but this instance never "
                "ran a load. Build it with TaskQSettings.load(), "
                ".load_from_dict({...}), or .load_with_overrides({...}) before passing it "
                "to a web router factory."
            )
        return settings
    if isinstance(settings, Mapping):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: the annotation is caller guidance, not a runtime gate; a non-mapping object must raise the TypeError below rather than an AttributeError from the resolver.
        return TaskQSettings.load_with_overrides(settings)
    raise TypeError(
        "router 'settings' must be a loaded TaskQSettings, a mapping of settings field "
        f"names to raw values, or None; got {type(settings).__name__}"
    )
