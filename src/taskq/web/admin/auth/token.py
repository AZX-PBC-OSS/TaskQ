"""Bearer-token auth dependency for machine-to-machine access.

Suitable for Prometheus scrapers, kubelet probes, CI scripts, and other
non-interactive clients where an OIDC/SAML login flow is impractical.

The dependency lives in :mod:`taskq.web._token_auth` so lightweight routers can
reuse it without importing the admin UI; this module re-exports the same
callable for backward compatibility.
"""

from taskq.web._token_auth import token_auth

__all__ = ["token_auth"]
