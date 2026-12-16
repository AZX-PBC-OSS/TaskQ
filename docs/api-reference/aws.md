# AWS IAM RDS

`RdsIamProvider` and `fetch_rds_iam_token` issue short-lived IAM credentials
for RDS Postgres. Both come from the optional `taskq-py[aws]` extra and use
`boto3` under the hood.

The [Managed identities guide](../guides/managed-identities.md) covers the
prerequisites, IAM policy, and a full worker example.

::: taskq.aws
