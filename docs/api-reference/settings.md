# Settings

`taskq.settings` defines the environment-backed configuration models:
`TaskQSettings` for clients and commands, `WorkerSettings` for workers, and the
nested `OIDCSettings` and `SAMLSettings` SSO models.

The [Configuration guide](../guides/configuration.md) explains cascading
`.env` discovery, blank-value handling, and runtime overrides. The
[Configuration reference](../guides/configuration/reference.md) lists every
`TASKQ_*` variable with its default and bounds. The [SSO guide](../guides/sso.md)
covers the OIDC and SAML settings.

::: taskq.settings
    options:
      members:
        - ActorDefaultsMode
        - LibpqPostgresDsn
        - OIDCSettings
        - SAMLSettings
        - TaskQSettings
        - WorkerBootPolicy
        - WorkerSettings
        - validate_actor_defaults_mode
