# Security Policy

## Reporting a Vulnerability

We take security vulnerabilities seriously. If you discover a security vulnerability in TaskQ, please report it responsibly.

**Do NOT open a public GitHub issue for security vulnerabilities.**

Instead, please use [GitHub Security Advisories](https://github.com/AZX-PBC-OSS/TaskQ/security/advisories/new) to report vulnerabilities privately.

## Response Timeline

- **Acknowledgment:** Within 48 hours
- **Initial Assessment:** Within 5 business days
- **Fix or Mitigation:** Depends on severity, typically within 30 days for high-severity issues

## Scope

This policy covers the TaskQ Python package and its CI/CD pipeline. Vulnerabilities in third-party dependencies should be reported to their respective maintainers.

## Release supply chain

Every release publishes a CycloneDX bill of materials (`sbom.cdx.json`, generated
with `uv export --format cyclonedx1.5 --locked --all-extras --no-dev`), kept as
the `release-sbom` workflow artifact for 90 days and attached to the GitHub
release. Publication is blocked by a Trivy scan of the built container image
that fails the release on any fixable `CRITICAL` or `HIGH` finding, and by a
gate requiring the tagged commit's `ci.yaml` run to be green.

## Network listeners

Standalone and workgroup-child worker health transports are unauthenticated by
design and are meant for the pod network: the worker health Unix socket
(`TASKQ_HEALTH_SOCKET_PATH` — the field fallback is `/tmp/taskq_health.sock`,
while a worker booted with no explicit path binds the per-process default
`/tmp/taskq_health_<pid>.sock` — plus a standalone `taskq worker`'s optional
TCP listener `TASKQ_HEALTH_PORT`) serves three process gauges, and each
worker's Prometheus scrape (`TASKQ_METRICS_PORT` on a standalone worker, or
explicit per-worker `[[workers]].metrics_port` in a workgroup, with the
`[prometheus]` extra) serves metric series naming actors, queues, and
exception classes. Neither carries payloads or credentials, but neither
authenticates its clients: bind them to a loopback or pod-network interface
and do not expose them to untrusted networks.

Two surfaces **are** token-gated by `TASKQ_HEALTH_TOKEN`:

- The **admin UI** (`taskq ui serve`) health and metrics routes, served through
  FastAPI.
- The **workgroup supervisor's aggregate TCP health listener**
  (`[supervisor].health_port` or `TASKQ_HEALTH_PORT` under
  `taskq workgroup start`), serving aggregate `GET`/`HEAD` `/live` and `/ready`
  across all managed children (workgroup children themselves never bind TCP
  health listeners).

In a non-dev environment both surfaces fail closed at startup unless
`TASKQ_HEALTH_TOKEN` is set (or `TASKQ_HEALTH_REQUIRE_TOKEN=false` explicitly
opts out, emitting a startup warning).

## Disclosure

We follow coordinated disclosure. Once a fix is released, we will publish a GitHub Security Advisory with credit to the reporter (unless they prefer to remain anonymous).
