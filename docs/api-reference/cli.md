# CLI

The `taskq` console entry point, a Typer application.

The directive below renders `taskq.cli` as a Python module: the Typer
sub-applications and the command callbacks behind each subcommand. That is the
implementation. Flags, defaults, exit codes, and example output live in the
[CLI reference](../guides/cli.md), which is the operator-facing document for
every subcommand.

The subcommand groups are `taskq worker`, `taskq migrate`, `taskq doctor`,
`taskq insights`, `taskq ui`, `taskq actor-config`, `taskq queues`,
`taskq dlq`, and `taskq roles` (`sql`, `apply`, `verify`). The workflow engine
adds `taskq flows` (`list`, `status`, `holds`, `signal`, `resolve`, `cancel`,
`retry`) and `taskq wf cache` (`list`, `evict`).

- `taskq flows` examples: [CLI reference](../guides/cli.md) and the
  [workflow guide's diagnosis section](../guides/workflows.md).
- `taskq wf cache` examples: [workflow guide's cache section](../guides/workflows.md).
- `taskq roles` examples: [Database roles](../guides/database-roles.md).

## Module reference

::: taskq.cli
