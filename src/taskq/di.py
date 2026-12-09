"""Public DI declaration surface."""

from taskq._di._resolve import NO_DI_REGISTRY, DIRegistryResolutionError, resolve_di_registry
from taskq._di.registry import ProviderRegistry
from taskq._di.scope import LifecycleDetectionWarning, Scope
from taskq._di.types import ProviderLifecycle
from taskq.constants import NO_DI_REGISTRY_REF

__all__ = [
    "NO_DI_REGISTRY",
    "NO_DI_REGISTRY_REF",
    "DIRegistryResolutionError",
    "LifecycleDetectionWarning",
    "ProviderLifecycle",
    "ProviderRegistry",
    "Scope",
    "resolve_di_registry",
]
