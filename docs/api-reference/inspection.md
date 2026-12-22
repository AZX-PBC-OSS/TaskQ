# Job Inspection

`taskq.inspection` walks a job's `parent_id` lineage, paginates direct
children, and paginates durable decision records without importing the
workflows package.

`JobInspector` is the public inspector; `JobsClient.get_job_tree()`,
`list_children()`, and `list_decisions()` delegate to it. The [Run review,
decisions, and actor lineage
guide](../guides/run-review-and-lineage.md#actor-lineage-and-job-decisions)
walks the read surfaces, and the [Clients API reference](client.md) documents
the delegating client methods.

The read types returned by the inspector are neutral carriers defined in
`taskq._decisions` and re-exported on the package: records and receipts render
as [`DecisionRecord`][taskq.DecisionRecord],
[`DecisionReceipt`][taskq.DecisionReceipt], [`DecisionPage`][taskq.DecisionPage],
and [`Page`][taskq.Page] in the [Package overview](taskq.md).

::: taskq.inspection
    options:
      members:
        - JobInspector
        - JobTreeView
        - LineageNode
