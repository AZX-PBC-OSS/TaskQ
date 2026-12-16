# HashiCorp Vault

`VaultDynamicDbProvider` reads short-lived database credentials from the Vault
database secrets engine. It ships in the optional `taskq-py[vault]` extra and
uses `hvac`.

The [Managed identities guide](../guides/managed-identities.md) covers the
Vault policy, the secret engine setup, and a full worker example.

::: taskq.vault
