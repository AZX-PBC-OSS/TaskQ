# Dead Letters

`taskq.dlq` defines the dead-letter vocabulary, carriers, cursor codec, redrive
argument validation, and classification helpers. A dead letter is a scalar
reference to a terminal job that needs operator intervention, never a copy of
its payload or result.

The [Dead letters guide](../guides/dead-letters.md) is the canonical walkthrough:
capture, reason precedence, `vanilla` versus `workflow_node`, triage, redrive,
discard, and pruning. The [Clients API reference](client.md) documents the
`JobsClient` and `TaskQ` dead-letter methods, and the [CLI reference](cli.md)
covers the `taskq dlq` commands.

::: taskq.dlq
    options:
      members:
        - DEAD_LETTER_OWNER_KINDS
        - DEAD_LETTER_REASONS
        - DEAD_LETTER_SOURCE_STATUSES
        - DEAD_LETTER_STATES
        - REDRIVE_METADATA_STRIP_KEYS
        - WORKFLOW_RETRY_COMMAND_PLACEHOLDER
        - DeadLetterEntry
        - DeadLetterFilter
        - DeadLetterOwnerKind
        - DeadLetterPage
        - DeadLetterReason
        - DeadLetterSourceStatus
        - DeadLetterState
        - DeadLetterSummary
        - DiscardBatchResult
        - RedriveBatchResult
        - RedriveOutcome
        - RedriveSourceFacts
        - RedriveStatus
        - classify_dead_letter_reason
        - classify_redrive_refusal
        - decode_dead_letter_cursor
        - encode_dead_letter_cursor
        - parse_dead_letter_owner_kind
        - parse_dead_letter_reason
        - parse_dead_letter_source_status
        - parse_dead_letter_state
        - validate_redrive_arguments
        - workflow_retry_command
