"""The multi-tenant workflow demo definitions: two tenants' runs, one keyed
rate limit, one queue.

The keyed ref is declared on the map (``rate_limits=``): each item body's
row carries its own tenant's concrete bucket name (``tenant-api:<tenant>``),
resolved from the item payload at the fork. At claim, each item spends one
token from its tenant's own PostgreSQL-backed bucket, so one tenant's
saturation never gates another. Each run's rows are born with the run's
``flow_id`` as their fairness key, ready for a round-robin queue policy.
"""

from __future__ import annotations

from pydantic import BaseModel

from taskq.ratelimit import KeyedRateLimitRef
from taskq.workflows import (
    Promise,
    StepContext,
    WorkflowApp,
    build,
    map_source,
    step,
)

#: The queue every row of the workflow demo rides.
QUEUE = "tenants"

#: How many items each tenant's run forks.
ITEMS_PER_TENANT = 3


class TenantRun(BaseModel):
    tenant: str


class Item(BaseModel):
    tenant_id: str
    seq: int


class Processed(BaseModel):
    tag: str
    seq: int


async def source(ctx: StepContext) -> list[Item]:
    # The run's own input names this run's tenant: two runs of one graph, one
    # tenant each.
    params = TenantRun.model_validate(ctx.input)
    return [Item(tenant_id=params.tenant, seq=i) for i in range(ITEMS_PER_TENANT)]


async def process_item(ctx: StepContext, value: Item) -> Processed:
    _ = ctx
    return Processed(tag=f"{value.tenant_id}:{value.seq}", seq=value.seq)


async def last(ctx: StepContext, value: list[Processed]) -> Processed:
    _ = ctx
    # The terminal item is selected by its own sequence so the result does not
    # depend on the order the concurrent map children finished in.
    return max(value, key=lambda item: item.seq)


#: The keyed per-tenant rate limit. A fixed quota equal to one run's item count
#: keeps the scenario deterministic and free of wall-clock refills while still
#: acquiring one token per item from the tenant's own PostgreSQL-backed bucket.
TENANT_API = KeyedRateLimitRef.typed(
    Item,
    base_name="tenant-api",
    key_fn=lambda payload: payload.tenant_id,
    capacity=float(ITEMS_PER_TENANT),
    refill_per_second=0.0,
    backend="postgres",
)

tenant_app = WorkflowApp()


@tenant_app.workflow("tenant_pipeline")
def tenant_pipeline() -> Promise[Processed]:
    source_step = step(source, key="source", queue=QUEUE)
    mapped = map_source(source_step, process_item, queue=QUEUE, rate_limits=[TENANT_API])
    return build(step(last, mapped, key="last", queue=QUEUE))
