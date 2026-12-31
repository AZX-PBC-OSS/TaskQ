"""Static typing of cron declarations and the schedule client surfaces.

Run:  uv run --no-sync python tests/typeprobe/_gate.py

An ``ActorRef`` carries its payload model, so the declaration and schedule
CRUD surfaces can bind a schedule's payload to that model statically while
keeping the legacy string-actor and raw-dict callers working. The green face
pins every accepted shape on ``cron``, ``create_schedule``,
``converge_schedule``, ``update_schedule``, ``list_schedules`` and
``ActorsClient``; the red face pins the mismatches those overloads must
reject: another actor's payload model, a raw dict where a typed actor
demands its model, a factory returning the wrong model, and a payload
combined with a factory.
"""

from __future__ import annotations

from typing import assert_type

from pydantic import BaseModel

from taskq import (
    ActorConfigRow,
    DeregisterResult,
    JobsClient,
    PayloadFactoryCallable,
    ScheduleDisabledBy,
    TaskQ,
    TaskQClient,
    actor,
    cron,
)
from taskq._ids import new_uuid
from taskq.actor import ActorRef
from taskq.client._actors import ActorsClient
from taskq.cron import CronScheduleSpec, ScheduleConvergenceResult, ScheduleHandle, ScheduleRecord


class Payload(BaseModel):
    value: int = 0


class OtherPayload(BaseModel):
    other: str = ""


class Result(BaseModel):
    total: int = 0


@actor(name="cron_schedule_typed_produce")
async def produce(payload: Payload) -> Result:
    return Result(total=payload.value)


def build_payload() -> Payload:
    return Payload(value=1)


async def build_payload_async() -> Payload:
    return Payload(value=2)


def build_dict_payload() -> dict[str, str]:
    return {"value": "1"}


async def build_dict_payload_async() -> dict[str, str]:
    return {"value": "2"}


def build_other_payload() -> OtherPayload:
    return OtherPayload()


# ── Valid usage ──────────────────────────────────────────────────────────


def cron_binds_a_typed_actor_to_its_payload_model() -> CronScheduleSpec:
    """Green face: a typed ref takes its own payload model, a factory of it, or neither."""
    model_spec = cron("0 * * * *", produce, static_payload=Payload(value=1))
    assert_type(model_spec, CronScheduleSpec)

    sync_factory_spec = cron("0 * * * *", produce, payload_factory=build_payload)
    assert_type(sync_factory_spec, CronScheduleSpec)

    async_factory_spec = cron("0 * * * *", produce, payload_factory=build_payload_async)
    assert_type(async_factory_spec, CronScheduleSpec)

    dotted_factory_spec = cron("0 * * * *", produce, payload_factory="myapp.payloads.build_payload")
    assert_type(dotted_factory_spec, CronScheduleSpec)

    payloadless_spec = cron("0 * * * *", produce, name="hourly", timezone="Europe/Amsterdam")
    assert_type(payloadless_spec, CronScheduleSpec)
    _ = cron("0 * * * *", produce, overlap="allow")
    _ = cron("0 * * * *", produce, overlap="skip")
    return payloadless_spec


def cron_keeps_string_actor_and_dict_callers_working() -> None:
    """Green face: the legacy string-actor door keeps dicts, models, and paths."""
    _ = cron("0 * * * *", "produce", static_payload={"value": 1})
    _ = cron("0 * * * *", produce.name, static_payload=Payload(value=1))
    _ = cron("0 * * * *", produce.name, payload_factory=build_payload)
    _ = cron("0 * * * *", produce.name, payload_factory=build_dict_payload)
    _ = cron("0 * * * *", produce.name, payload_factory=build_dict_payload_async)
    _ = cron(
        "0 * * * *", produce.name, payload_factory="myapp.payloads.build_payload", enabled=False
    )
    _ = cron("0 * * * *", "produce", overlap="skip")


def accepts_an_actor_ref_argument(ref: ActorRef[Payload, Result]) -> None:
    """A wrapper forwarding a caller's declared ref keeps its specialization."""
    _ = cron("0 * * * *", ref, static_payload=Payload())


async def jobs_client_accepts_typed_schedule_payloads(client: JobsClient) -> None:
    """Green face: every accepted ``create_schedule`` and ``converge_schedule`` shape."""
    handle = await client.create_schedule(produce, "0 * * * *", static_payload=Payload(value=1))
    assert_type(handle, ScheduleHandle)
    _ = await client.create_schedule(produce, "0 * * * *", static_payload={"value": 1})
    _ = await client.create_schedule(produce, "0 * * * *")
    _ = await client.create_schedule(produce, "0 * * * *", payload_factory=build_payload)
    _ = await client.create_schedule(produce, "0 * * * *", payload_factory=build_payload_async)
    _ = await client.create_schedule(produce, "0 * * * *", payload_factory="myapp.payloads.build")
    _ = await client.create_schedule("produce", "0 * * * *", static_payload=Payload(value=1))
    _ = await client.create_schedule("produce", "0 * * * *", payload_factory=build_payload)
    _ = await client.create_schedule("produce", "0 * * * *", payload_factory=build_dict_payload)
    _ = await client.create_schedule(produce, "0 * * * *", overlap="skip")
    _ = await client.create_schedule("produce", "0 * * * *", overlap="allow")

    converged = await client.converge_schedule(
        produce, "0 * * * *", static_payload=Payload(value=1), name="hourly"
    )
    assert_type(converged, ScheduleConvergenceResult)
    _ = await client.converge_schedule(produce, "0 * * * *", static_payload={"value": 1})
    _ = await client.converge_schedule(produce, "0 * * * *")
    _ = await client.converge_schedule(produce, "0 * * * *", payload_factory=build_payload)
    _ = await client.converge_schedule("produce", "0 * * * *", static_payload=Payload(value=1))
    _ = await client.converge_schedule(
        "produce", "0 * * * *", payload_factory=build_dict_payload_async
    )
    _ = await client.converge_schedule(produce, "0 * * * *", overlap="skip")


async def jobs_client_accepts_typed_updates_and_actor_filters(client: JobsClient) -> None:
    """Green face: updates take a model or a callable, and filters take a ref."""
    updated = await client.update_schedule(
        new_uuid(), static_payload=Payload(value=1), enabled=True
    )
    assert_type(updated, ScheduleRecord)
    _ = await client.update_schedule(new_uuid(), payload_factory=build_payload)
    _ = await client.update_schedule(new_uuid(), payload_factory=build_dict_payload)
    _ = await client.update_schedule(new_uuid(), payload_factory="myapp.payloads.build")
    _ = await client.update_schedule(new_uuid(), static_payload={"value": 1})
    _ = await client.update_schedule(new_uuid(), overlap="skip")
    _ = await client.update_schedule(new_uuid(), overlap=None)

    schedules = await client.list_schedules(
        actor=produce,
        enabled=True,
        disabled_by="auto",
        limit=25,
        cursor=new_uuid(),
    )
    assert_type(schedules, list[ScheduleRecord])
    _ = await client.list_schedules(actor=produce.name)
    _ = await client.list_schedules(
        actor=produce.name,
        enabled=False,
        disabled_by="operator",
        limit=1,
        cursor=str(new_uuid()),
    )
    _ = await client.list_schedules(disabled_by=None, limit=None, cursor=None)


def schedule_disabled_by_is_usable_from_taskq() -> ScheduleDisabledBy:
    """Green face: the public schedule-disabled-by alias accepts its two values."""
    value: ScheduleDisabledBy = "auto"
    return value


def _accept_factory(factory: PayloadFactoryCallable) -> PayloadFactoryCallable:
    return factory


def payload_factory_alias_is_importable_from_taskq(
    factory: PayloadFactoryCallable,
) -> PayloadFactoryCallable:
    """Green face: ``PayloadFactoryCallable`` is public on ``taskq`` and accepts all factory shapes."""
    assert_type(_accept_factory(build_payload), PayloadFactoryCallable)
    assert_type(_accept_factory(build_payload_async), PayloadFactoryCallable)
    assert_type(_accept_factory(build_dict_payload), PayloadFactoryCallable)
    assert_type(_accept_factory(build_dict_payload_async), PayloadFactoryCallable)
    assert_type(factory, PayloadFactoryCallable)
    _ = cron("0 * * * *", "produce", payload_factory=factory)
    return factory


async def taskq_protocol_and_facade_accept_the_same_shapes(
    client: TaskQClient, facade: TaskQ
) -> None:
    """Green face: the injection protocol and the production facade carry the overloads."""
    from_protocol = await client.create_schedule(produce, "0 * * * *", static_payload=Payload())
    assert_type(from_protocol, ScheduleHandle)
    _ = await client.create_schedule(produce, "0 * * * *", overlap="skip")
    _ = await client.converge_schedule(produce, "0 * * * *", payload_factory=build_payload)
    protocol_schedules = await client.list_schedules(
        actor=produce,
        enabled=False,
        disabled_by="auto",
        limit=10,
        cursor=str(new_uuid()),
    )
    assert_type(protocol_schedules, list[ScheduleRecord])

    from_facade = await facade.create_schedule(produce, "0 * * * *", payload_factory=build_payload)
    assert_type(from_facade, ScheduleHandle)
    _ = await facade.create_schedule(produce, "0 * * * *", overlap="skip")
    _ = await facade.converge_schedule(produce, "0 * * * *", static_payload=Payload())
    _ = await facade.update_schedule(new_uuid(), static_payload=Payload())
    facade_schedules = await facade.list_schedules(
        actor=produce,
        enabled=False,
        disabled_by="operator",
        limit=10,
        cursor=new_uuid(),
    )
    assert_type(facade_schedules, list[ScheduleRecord])
    _ = await facade.list_schedules(
        actor=produce.name,
        disabled_by="auto",
        limit=1,
        cursor=str(new_uuid()),
    )


async def actors_client_accepts_actor_symbols(actors: ActorsClient) -> None:
    """Green face: configuration calls take a ref exactly like a name."""
    row = await actors.get(produce)
    assert_type(row, ActorConfigRow | None)

    tuned = await actors.set_capacity(produce, max_concurrent=2, max_pending=None)
    assert_type(tuned, ActorConfigRow | None)

    deregistered = await actors.deregister(produce, force=True)
    assert_type(deregistered, DeregisterResult)

    by_name = await actors.get(produce.name)
    assert_type(by_name, ActorConfigRow | None)


async def legacy_union_actor_arguments_remain_accepted(
    client: JobsClient,
    facade: TaskQ,
    protocol: TaskQClient,
    target: str | ActorRef[Payload, Result],
    factory: str | None,
    payload: dict[str, object] | None,
) -> None:
    """The pre-overload signature accepted union actors and optional legacy arguments."""
    _ = await client.create_schedule(
        target, "0 * * * *", payload_factory=factory, static_payload=payload
    )
    _ = await client.converge_schedule(
        target, "0 * * * *", payload_factory=factory, static_payload=payload
    )
    _ = await facade.create_schedule(
        target, "0 * * * *", payload_factory=factory, static_payload=payload
    )
    _ = await facade.converge_schedule(
        target, "0 * * * *", payload_factory=factory, static_payload=payload
    )
    _ = await protocol.create_schedule(
        target, "0 * * * *", payload_factory=factory, static_payload=payload
    )
    _ = await protocol.converge_schedule(
        target, "0 * * * *", payload_factory=factory, static_payload=payload
    )


# ── Invalid usage ────────────────────────────────────────────────────────


def rejects_another_actors_payload_model() -> None:
    cron(
        "0 * * * *", produce, static_payload=OtherPayload()
    )  # MUST_ERROR(reportArgumentType, no-matching-overload): produce accepts Payload, not OtherPayload


def rejects_a_raw_dict_for_a_typed_cron_declaration() -> None:
    cron(
        "0 * * * *", produce, static_payload={"value": 1}
    )  # MUST_ERROR(reportArgumentType, no-matching-overload): a typed ref demands its payload model


def rejects_a_factory_returning_another_model() -> None:
    cron(
        "0 * * * *", produce, payload_factory=build_other_payload
    )  # MUST_ERROR(reportArgumentType, no-matching-overload): the factory must return Payload


def rejects_a_payload_together_with_a_factory() -> None:
    cron(
        "0 * * * *", produce, static_payload=Payload(), payload_factory=build_payload
    )  # MUST_ERROR(reportArgumentType, no-matching-overload): mutually exclusive payload sources


async def rejects_another_actors_payload_model_on_create_schedule(client: JobsClient) -> None:
    await client.create_schedule(
        produce, "0 * * * *", static_payload=OtherPayload()
    )  # MUST_ERROR(reportArgumentType, no-matching-overload): another actor's payload model


async def rejects_a_factory_returning_another_model_on_create_schedule(client: JobsClient) -> None:
    await client.create_schedule(
        produce, "0 * * * *", payload_factory=build_other_payload
    )  # MUST_ERROR(reportArgumentType, no-matching-overload): the factory must return Payload


async def rejects_another_actors_payload_model_on_converge_schedule(client: TaskQClient) -> None:
    await client.converge_schedule(
        produce, "0 * * * *", static_payload=OtherPayload()
    )  # MUST_ERROR(reportArgumentType, no-matching-overload): the protocol carries the same overloads


async def rejects_a_non_actor_schedule_filter(client: JobsClient) -> None:
    await client.list_schedules(
        actor=42
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): not a ref or a name


async def rejects_an_unknown_disabled_by_filter(client: JobsClient) -> None:
    await client.list_schedules(
        disabled_by="bogus"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): disabled_by is auto or operator


async def rejects_a_non_int_schedule_limit(client: JobsClient) -> None:
    await client.list_schedules(
        limit="5"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): limit is an int or None


async def rejects_an_invalid_schedule_cursor_type(client: JobsClient) -> None:
    await client.list_schedules(
        cursor=123
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): cursor is a UUID or canonical string


async def rejects_a_non_payload_update(client: JobsClient) -> None:
    await client.update_schedule(
        new_uuid(), static_payload=42
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): neither a model nor a dict


async def rejects_a_non_actor_configuration_target(actors: ActorsClient) -> None:
    await actors.deregister(
        42
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): not a ref or a name


def rejects_an_invalid_cron_overlap_literal() -> None:
    cron(
        "0 * * * *", produce, overlap="bogus"
    )  # MUST_ERROR(reportArgumentType, no-matching-overload): overlap is allow or skip


async def rejects_an_invalid_overlap_on_create_schedule(client: JobsClient) -> None:
    await client.create_schedule(
        produce, "0 * * * *", overlap="bogus"
    )  # MUST_ERROR(reportArgumentType, no-matching-overload): overlap is allow or skip


async def rejects_an_invalid_overlap_on_converge_schedule(client: TaskQClient) -> None:
    await client.converge_schedule(
        produce, "0 * * * *", overlap="bogus"
    )  # MUST_ERROR(reportArgumentType, no-matching-overload): overlap is allow or skip


async def rejects_an_invalid_overlap_on_update_schedule(client: JobsClient) -> None:
    await client.update_schedule(
        new_uuid(), overlap="bogus"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): overlap is allow or skip
