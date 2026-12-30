# SSO and SAML

The TaskQ admin UI can authenticate users through OpenID Connect (OIDC) or
SAML. OIDC is the recommended option and works with Microsoft Entra ID and any
OIDC provider. SAML is available for identity providers that require it.

Both are opt-in. The default, `TASKQ_SSO_BACKEND=none`, leaves authentication
to your own dependency or reverse proxy.

## Which protocol?

| | OIDC (`taskq-py[oidc]`) | SAML (`taskq-py[saml]`) |
|---|---|---|
| native dependencies | none, pure Python | none on common platforms |
| setup | app registration or client credentials | metadata exchange with the identity provider |
| Entra | app registrations | enterprise applications |
| when to use | default for new deployments | only when an identity provider or compliance rule requires SAML |

Choose OIDC unless you have a specific reason not to.

## Quick start with OIDC

```sh
pip install 'taskq-py[fastapi]' 'taskq-py[oidc]'

export TASKQ_SSO_BACKEND=oidc
export TASKQ_OIDC_ISSUER='https://login.microsoftonline.com/{tenant}/v2.0'
export TASKQ_OIDC_CLIENT_ID='your-client-id'
export TASKQ_OIDC_CLIENT_SECRET='your-client-secret'
export TASKQ_OIDC_REDIRECT_URI='https://admin.example.com/admin/callback'
export TASKQ_OIDC_SESSION_SECRET="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"

taskq ui serve
```

The CLI reads `TASKQ_SSO_BACKEND` and the matching settings, builds the auth
bundle, and mounts `/login`, `/callback`, and `/logout` beside the admin router
at `/admin`. With `TASKQ_SSO_BACKEND=oidc` or `saml`, the SSO dependency is
passed to `create_router()` and satisfies the admin's fail-closed auth check.

For local development over plain HTTP, set `TASKQ_ENVIRONMENT=dev` so session
cookies are not marked `Secure`.

## OIDC configuration

`OIDCAuthConfig` fields:

| Field | Default | Environment variable |
|---|---|---|
| `issuer` | required | `TASKQ_OIDC_ISSUER` |
| `client_id` | required | `TASKQ_OIDC_CLIENT_ID` |
| `client_secret` | required | `TASKQ_OIDC_CLIENT_SECRET` |
| `redirect_uri` | required | `TASKQ_OIDC_REDIRECT_URI` |
| `session_secret` | required | `TASKQ_OIDC_SESSION_SECRET` |
| `session_max_age_seconds` | `28800` | `TASKQ_OIDC_SESSION_MAX_AGE_SECONDS` |
| `scope` | `openid profile email` | `TASKQ_OIDC_SCOPE` |
| `group_claim` | `None` | `TASKQ_OIDC_GROUP_CLAIM` |
| `allowed_groups` | empty | `TASKQ_OIDC_ALLOWED_GROUPS` (comma-separated) |
| `group_resolver` | `None` | programmatic only |

Use at least 32 random bytes for `session_secret`. Rotating it invalidates every
outstanding session at once; there is no session store to flush.

### Login flow

1. `/login` generates a PKCE code verifier, a state value, and a nonce. It
   stores them in a short-lived signed cookie and redirects to the identity
   provider.
2. `/callback` validates `state`, exchanges the code for tokens, validates the
   ID token's issuer, audience, and signature through the provider's JWKS, and
   builds `IdentityClaims`. It sets the session cookie and redirects to the
   admin root.
3. `/logout` is a POST with a session-bound CSRF token. It clears the session
   cookie and redirects to the admin root. `GET /logout` returns `405`.

Any callback error redirects with `?error=authentication+failed`. The
exception detail is logged server-side, never shown to the browser.

### Discovery and JWKS cache

The discovery document and JWKS are cached per issuer for 300 seconds, bounded
to the 16 most recently used issuers. A failed refresh invalidates the entry,
so the next request fetches fresh data instead of serving a stale document. A
rotated signing key is picked up when the entry expires. The cache is
process-local, so replicas fetch independently.

### Group overage on Entra

When a user belongs to more than about 200 groups, Entra omits the `groups`
claim and sends a marker instead. Supply a `group_resolver` to fetch groups
from Microsoft Graph. Add `Group.Read.All` to `TASKQ_OIDC_SCOPE`.

```python
import httpx2

from taskq.web.admin.auth import OIDCAuthConfig, OIDCTokenContext, create_oidc_auth


async def graph_group_resolver(ctx: OIDCTokenContext) -> frozenset[str]:
    if ctx.access_token is None:
        return frozenset()
    headers = {"Authorization": f"Bearer {ctx.access_token}"}
    groups: set[str] = set()
    url = "https://graph.microsoft.com/v1.0/me/memberOf?$select=id"
    async with httpx2.AsyncClient() as client:
        while url:
            resp = await client.get(url, headers=headers)
            resp.raise_for_status()
            data = resp.json()
            for group in data.get("value", []):
                if group.get("@odata.type", "").endswith("group"):
                    groups.add(group["id"])
            url = data.get("@odata.nextLink")
    return frozenset(groups)


config = OIDCAuthConfig(
    issuer="https://login.microsoftonline.com/{tenant}/v2.0",
    client_id="...",
    client_secret="...",
    redirect_uri="https://admin.example.com/admin/callback",
    session_secret="...",
    scope="openid profile email Group.Read.All",
    group_claim="groups",
    allowed_groups=frozenset({"admin-group-object-id"}),
    group_resolver=graph_group_resolver,
)
bundle = create_oidc_auth(config, base_path="/admin")
```

## SAML configuration

`SAMLAuthConfig` fields:

| Field | Default | Environment variable |
|---|---|---|
| `entity_id` | required | `TASKQ_SAML_ENTITY_ID` |
| `acs_url` | required | `TASKQ_SAML_ACS_URL` |
| `idp_entity_id` | required | `TASKQ_SAML_IDP_ENTITY_ID` |
| `idp_sso_url` | required | `TASKQ_SAML_IDP_SSO_URL` |
| `idp_x509_cert` | required (PEM) | `TASKQ_SAML_IDP_X509_CERT` |
| `sp_x509_cert` | `None` | `TASKQ_SAML_SP_X509_CERT` |
| `sp_private_key` | `None` | `TASKQ_SAML_SP_PRIVATE_KEY` |
| `session_secret` | required | `TASKQ_SAML_SESSION_SECRET` |
| `session_max_age_seconds` | `28800` | `TASKQ_SAML_SESSION_MAX_AGE_SECONDS` |
| `group_attribute` | `None` | `TASKQ_SAML_GROUP_ATTRIBUTE` |
| `allowed_groups` | empty | `TASKQ_SAML_ALLOWED_GROUPS` (comma-separated) |
| `allow_cookieless_fallback` | `false` | `TASKQ_SAML_ALLOW_COOKIELESS_FALLBACK` |

Routes:

- `/login` builds an `AuthnRequest` and redirects to the identity provider.
- `/callback` is the ACS endpoint. It validates the signed response and the
  correlation cookie, extracts NameID and attributes into `IdentityClaims`,
  sets the session cookie, and redirects to the admin root. A POST carrying
  no valid correlation cookie is refused before its body is read when
  `allow_cookieless_fallback` is off, except that a declared-length host
  limit can replace the response with plain-text `413` as noted below. For
  requests admitted by that check, including cookie-less fallback requests,
  the body is capped at 1 MiB: an oversized urlencoded, chunked, or multipart
  body answers `413` before it is fully parsed.
- `/metadata` returns SP metadata XML for provider configuration.
- `/logout` is a POST with the session-bound CSRF token. The signed session
  cookie is verified before any form data is read, and the body is capped at
  16 KiB on both SSO backends; a declared-length host limit can replace the
  response with plain-text `413` as noted below.

A host application whose installed FastAPI version supports
`FastAPI(max_body_size=...)` (the project floors are `fastapi>=0.140.0` and
`starlette>=1.3.1`; older versions do not accept the option) can configure a
tighter host limit that continues to apply alongside these caps. When a
declared `Content-Length` exceeds that host limit, the framework replaces the
response at response start with a plain-text `413 Content Too Large` even
though the router's cookie and CSRF checks still run, so a declared oversized
callback or logout POST can answer plain text `413` rather than the redirect
or `403` described above. A streamed body without a declared length is bounded
when it is read instead.

Only identity-provider-initiated login is unsupported in this release; the
user starts at `/login`.

### SAML container requirements

`python3-saml` depends on the `xmlsec` package. Prebuilt wheels exist for
Linux x86_64 and aarch64 (glibc and musl), macOS, and Windows, and they bundle
their native dependencies. On those platforms a plain `uv add
"taskq-py[saml]"` or `pip install` needs no system packages.

The production `taskq-worker` image contains no pip or uv. To add the extra,
extend a locally built image:

```dockerfile
FROM taskq-worker
USER root
COPY --from=ghcr.io/astral-sh/uv:0.13.17 /uv /usr/local/bin/uv
RUN UV_CACHE_DIR=/tmp/uv-cache uv pip install --python /app/.venv/bin/python "taskq-py[saml]"
USER taskq
COPY myapp/ myapp/
CMD ["taskq", "worker", "--actors", "myapp.actors:registry"]
```

The distribution is named `taskq-py`. The name `taskq` on PyPI is a different
package and has no `saml` extra.

An unsupported platform with no matching wheel falls back to building
`xmlsec` from source and needs:

```dockerfile
RUN apt-get update && apt-get install -y --no-install-recommends \
        libxml2-dev libxmlsec1-dev libxmlsec1-openssl pkg-config build-essential \
    && rm -rf /var/lib/apt/lists/*
```

## Authorization

### Authentication only

When no group setting is configured (`group_claim=None` for OIDC or
`group_attribute=None` for SAML), any user who completes the login is
authorized.

This is the recommended setup for Entra. Turn on **User assignment required**
on the enterprise application and assign the users and groups who should have
admin access. Entra then refuses to issue a token to anyone else, and the group
overage case never comes up.

### Group allowlist

When `allowed_groups` is set, the auth dependency checks
`IdentityClaims.groups` against it. An empty intersection returns `403` for
browser and API callers alike, with no redirect to the identity provider.
Sending an authenticated user back there only loops them through the same
refusal.

If `allowed_groups` is non-empty and group membership cannot be determined, the
login is rejected and no session cookie is issued.

The dependency re-checks the allowlist on every request, so a change takes
effect for existing sessions on their next request.

### Interaction with `login_url` and `home_url`

When SSO is mounted with `create_router(login_url=..., home_url=...)`:

- Unauthenticated browser HTML navigations follow the SSO dependency's own
  `302` to the login path.
- htmx polls and non-HTML API requests receive `401`. On page routes, the admin
  error boundary honors `login_url` through `HX-Redirect`, so htmx performs a
  full-page navigation instead of swapping a login page into the table.
- Group-mismatch `403` responses render the access-denied page with the
  configured `home_url` and never redirect back to the identity provider.

## Entra ID walkthrough

### OIDC app registration

1. In Entra, open **App registrations** and create a new registration.
2. Set the redirect URI to `https://admin.example.com/admin/callback` on the
   Web platform.
3. Note the application (client) ID and directory (tenant) ID.
4. Create a client secret under **Certificates and secrets** and set
   `TASKQ_OIDC_CLIENT_SECRET`.
5. Set `TASKQ_OIDC_ISSUER` to
   `https://login.microsoftonline.com/{tenant_id}/v2.0`.
6. Optional: add the `groups` claim to the ID token under **Token
   configuration**, then set `TASKQ_OIDC_GROUP_CLAIM=groups` and
   `TASKQ_OIDC_ALLOWED_GROUPS` to the allowed group object IDs.
7. Optional, for overage: add the delegated Microsoft Graph
   `Group.Read.All` permission, set `TASKQ_OIDC_SCOPE=openid profile email
   Group.Read.All`, and supply a `group_resolver`.

### SAML enterprise application

1. In Entra, open **Enterprise applications**, create an application, and
   choose a non-gallery SAML app.
2. Under **Single sign-on**, set the identifier (entity ID) to
   `TASKQ_SAML_ENTITY_ID` and the reply URL (ACS URL) to
   `TASKQ_SAML_ACS_URL`.
3. Download the identity provider certificate and set
   `TASKQ_SAML_IDP_X509_CERT` to its PEM text.
4. Set `TASKQ_SAML_IDP_ENTITY_ID` and `TASKQ_SAML_IDP_SSO_URL` from the
   provider metadata.
5. Visit `https://admin.example.com/admin/metadata` to fetch SP metadata for
   the upload option.
6. Optional: add a group claim and set `TASKQ_SAML_GROUP_ATTRIBUTE` and
   `TASKQ_SAML_ALLOWED_GROUPS`.
7. Turn on **User assignment required** and assign the users and groups who
   should have admin access.

## Mounting into an existing FastAPI app

Build the SSO bundle and the admin bundle from the same settings, mount both,
and wire the admin lifespan as usual:

```python no-exec - needs TASKQ_OIDC_* settings and a live PostgreSQL pool
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI

from taskq.settings import TaskQSettings
from taskq.web.admin import create_router, setup_admin_state, teardown_admin_state
from taskq.web.admin.auth import OIDCAuthConfig, create_oidc_auth

settings = TaskQSettings.load()
oidc = settings.oidc
sso_config = OIDCAuthConfig(
    issuer=oidc.issuer,
    client_id=oidc.client_id,
    client_secret=oidc.client_secret.get_secret_value(),
    redirect_uri=oidc.redirect_uri,
    session_secret=oidc.session_secret.get_secret_value(),
    group_claim=oidc.group_claim,
    allowed_groups=oidc.allowed_groups_set,
)
sso_bundle = create_oidc_auth(sso_config, base_path="/admin")

bundle = create_router(
    schema=settings.schema_name,
    auth_dependency=sso_bundle.dependency,
    base_path="/admin",
    settings=settings,
)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    pool = await asyncpg.create_pool(str(settings.resolved_pg_dsn_direct))
    try:
        setup_admin_state(app, bundle, pg_pool=pool)
        yield
    finally:
        try:
            await pool.close()
        finally:
            teardown_admin_state(app)


app = FastAPI(lifespan=lifespan)
app.include_router(sso_bundle.router, prefix="/admin")
app.include_router(bundle.router, prefix="/admin")
```

The SAML version uses `SAMLAuthConfig` and `create_saml_auth` with the same
wiring.

`settings.oidc` and `settings.saml` are separate configuration objects with
their own `TASKQ_OIDC_*` and `TASKQ_SAML_*` prefixes. They stay
environment-backed even when the admin router receives programmatic settings.
A host that builds SSO configuration in code constructs the auth config
directly, as above.

SSO routes stay out of the host's OpenAPI schema unless you pass
`include_in_schema=True` to `create_oidc_auth(...)` or `create_saml_auth(...)`.
The same flag on `create_router(...)` governs only the admin routes.

## Sessions

Sessions are stateless signed cookies, created with
`itsdangerous.URLSafeTimedSerializer`. No Redis or database lookup is needed.
The payload holds `subject`, `email`, and `groups`. Cookies are `HttpOnly`,
`SameSite=Lax`, and `Secure` outside dev.

SAML sets a second short-lived cookie (`taskq_saml_request`, 5 minutes) that
ties the ACS callback to the `AuthnRequest` that started the login. The cookie
is `SameSite=None` when secure cookies are on, because a hosted provider posts
the assertion from another site. It is scoped to `/callback`.

OIDC sets `taskq_oidc_state` (5 minutes) with the state, PKCE verifier, and
nonce in one signed record.

The correlation cookie is signed with `session_secret`, so any replica sharing
the secret can verify it. Multi-replica deployments need no sticky sessions for
the normal cookie path.

SAML replay protection uses a shared Postgres table (`saml_replay_store`,
created by the migrations). A captured ACS POST replayed against a sibling
process is refused there, and records expire by TTL rather than under pressure.
The store needs the admin pool. A bare app with no TaskQ wiring falls back to
per-process records; an app the admin wired fails closed when its pool or
schema is missing rather than falling back. Each checkout is bounded by
`TASKQ_ADMIN_ACQUIRE_TIMEOUT`, and a timeout fails the callback without issuing
a session cookie.

### Cookie-less SAML fallback

Some browsers withhold `SameSite=None` cookies from a cross-site POST. A default
deployment refuses such a callback, and the user retries from the same browser
to get a fresh correlation cookie.

`TASKQ_SAML_ALLOW_COOKIELESS_FALLBACK=true` accepts an assertion with no usable
cookie when, after full signature and timestamp validation, its `InResponseTo`
names an `AuthnRequest` the receiving process issued in the last 5 minutes and
has not spent.

This weakens the binding between the response and the browser that posts it. A
party who starts a login, authenticates as themselves, and captures the signed
response without posting it can have a victim's browser post it within the
5-minute window, and the victim receives a session for that party's NameID. If
that does not fit your threat model, leave the flag off.

Two consequences of enabling it:

- The pending-request record is per process, so a cookie-less callback must
  reach the process that issued the login. Use sticky sessions, or expect an
  occasional retry.
- The record is capped at 10000 entries with soonest-to-expire eviction, so a
  flood of login starts can evict a real pending ID and force a retry.

OIDC has no such fallback. Its callback is a top-level GET, which browsers
allow `SameSite=Lax` cookies on, and PKCE cannot complete without the cookie's
code verifier.

### SSE streams

Long-lived SSE streams re-run session verification before every event and at
every keepalive tick. A session that expires, loses group membership, or has
its secret rotated ends the stream within one keepalive interval (at most
60 seconds). The browser reconnects and is refused with `401` or `403`, and the
user logs in again.

The re-check reads the request's cookie bytes and verifies the signature. It
makes no store or identity provider call. Server-side revocation of a
still-valid signed cookie is not possible; rotate `session_secret`, let the
session age out, or change `allowed_groups`.

Each re-check is bounded at 5 seconds. A hanging host verifier is treated as
revocation.

Streams built with TaskQ's own `create_auth_dependency` or `token_auth` get the
re-check automatically. A host supplying its own `auth_dependency` must pass
`session_verifier` to `create_router` (or `AdminBlueprint.bind(...)` for a
compiled blueprint) explicitly. Without it, the stream
authenticates once, and the routers log `admin-sse-no-session-verifier` and
`progress-stream-no-session-verifier` at startup.

### Logging out

Logout is a POST, not a GET. Both backends refuse `GET /logout` with `405`, so
a link, image, or forced navigation cannot end a session. The POST carries a
CSRF token derived from the live session cookie (an HMAC under
`session_secret`). The admin UI's sign-out control renders that token in a
hidden field.

The signed session cookie is verified before any form data is read, so a
missing, forged, or expired cookie answers `403` without reading the body,
unless a host-level limit replaces the response with plain-text `413` for a
declared oversized body as noted under SAML `Routes`. For a verified session,
logout bodies are capped at 16 KiB; anything larger answers `413` before the
form is fully parsed. A tighter host-level `FastAPI(max_body_size=...)` limit
continues to apply alongside the cap where the installed FastAPI and Starlette
versions support the option.

Integrations that used `GET /admin/logout` must switch to an authenticated
`POST /admin/logout` with the token. No endpoint ends a session without one.

## Machine-token auth

For scrapers, health checks, and scripts, `token_auth` provides a bearer-token
dependency with no extra packages:

```python no-exec - fragment, app and pool are bound by your app
from taskq.web.admin import create_router, setup_admin_state
from taskq.web.admin.auth import token_auth

health_dependency = token_auth("your-secret-token")

bundle = create_router(pool, auth_dependency=health_dependency, base_path="/admin")
setup_admin_state(app, bundle)
app.include_router(bundle.router, prefix="/admin")
```

The dependency compares tokens with `hmac.compare_digest` and raises
`HTTPException(401)` on a missing or mismatched token. An empty token or one
with non-ASCII characters raises `ValueError`.

With `taskq ui serve`, set `TASKQ_HEALTH_TOKEN` instead; the CLI applies it to
the health and metrics routes automatically.
