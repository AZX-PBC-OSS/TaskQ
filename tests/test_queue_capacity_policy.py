"""Unit tests for queue capacity policy validation, workgroup/CLI config,
routing-queue occupancy, wake signals, boot diagnostics, and OTel metrics."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from typing import Any, cast

import pytest
import structlog
from dotenvmodel import DotEnvModelError
from pydantic import BaseModel
from typer.testing import CliRunner

from taskq._cli_common import load_cli_settings
from taskq._ids import new_job_id, new_uuid
from taskq.actor import ActorRef, actor
from taskq.actor_config_ops import ActorConfigRow
from taskq.cli import app
from taskq.context import JobContext
from taskq.obs import _otel as otel_mod
from taskq.obs import (
    record_budgeted_dispatch_duration,
    record_budgeted_dispatch_failure,
    record_worker_queue_claims,
    set_otel_enabled,
    set_worker_queue_capacity_source,
)
from taskq.queue_capacity import (
    QueueCapacityPolicy,
    QueueCapacityValidationError,
    QueueWakeSignal,
    parse_queue_int_mapping,
)
from taskq.settings import SETTINGS_FIELDS_WITHOUT_QUEUE_CAPACITY_MAPS, WorkerSettings
from taskq.testing.assertions import plain_cli_output
from taskq.testing.otel import counter_data_points, histogram_points, setup_meter
from taskq.worker._bootstrap import _bootstrap_guards_and_registries, _main
from taskq.worker.cancel import ActiveJobRegistry
from taskq.worker.queue_ops import QueueRow
from taskq.worker.run import _emit_resolved_capacity_startup_lines
from taskq.worker.workgroup import WorkerSpec, WorkgroupConfig

runner = CliRunner()


class _Payload(BaseModel):
    value: int = 1


@actor(name="policy_test_actor", queue="default")
async def _policy_test_actor(payload: _Payload) -> None:
    del payload


_REGISTRY: MappingProxyType[str, ActorRef[Any, Any]] = MappingProxyType(
    {"policy_test_actor": _policy_test_actor}
)
_REGISTRY_PATH = "tests.test_queue_capacity_policy:_REGISTRY"


# ── WorkerSettings & QueueCapacityPolicy validation ────────────────────────


def test_settings_default_capacity_maps_empty_and_disabled() -> None:
    settings = WorkerSettings.load_from_dict({})
    assert settings.queue_concurrency_reserved == {}
    assert settings.queue_concurrency_weights == {}
    assert QueueCapacityPolicy.from_settings(settings) is None


def test_settings_loads_json_env_objects_and_resolves_sparse_weights() -> None:
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": "critical,default,bulk",
            "TASKQ_MAX_CONCURRENCY": "10",
            "TASKQ_QUEUE_CONCURRENCY_RESERVED": '{"critical": 3}',
            "TASKQ_QUEUE_CONCURRENCY_WEIGHTS": '{"critical": 4, "default": 2}',
        }
    )
    assert settings.queue_concurrency_reserved == {"critical": 3}
    assert settings.queue_concurrency_weights == {"critical": 4, "default": 2}

    policy = QueueCapacityPolicy.from_settings(settings)
    assert policy is not None
    assert policy.queues == ("critical", "default", "bulk")
    assert policy.max_concurrency == 10
    assert policy.total_reserved == 3
    assert policy.elastic_slots == 7
    assert dict(policy.reserved) == {"critical": 3, "default": 0, "bulk": 0}
    assert dict(policy.weights) == {"critical": 4, "default": 2, "bulk": 1}


def test_settings_rejects_duplicate_json_object_keys() -> None:
    with pytest.raises(DotEnvModelError, match="duplicate JSON object key"):
        WorkerSettings.load_from_dict(
            {
                "TASKQ_QUEUES": "a,b",
                "TASKQ_QUEUE_CONCURRENCY_RESERVED": '{"a": 1, "a": 2}',
            }
        )

    with pytest.raises(DotEnvModelError, match="duplicate JSON object key"):
        WorkerSettings.load_from_dict(
            {
                "TASKQ_QUEUES": "a,b",
                "TASKQ_QUEUE_CONCURRENCY_WEIGHTS": '{"b": 2, "b": 3}',
            }
        )


def test_settings_rejects_duplicate_subscribed_queues_without_budgets() -> None:
    with pytest.raises(DotEnvModelError, match="subscribed queues must be unique") as exc_info:
        WorkerSettings.load_from_dict({"TASKQ_QUEUES": "default,default"})
    message = str(exc_info.value)
    assert "duplicate queue(s): 'default'" in message
    assert "List each queue once." in message
    assert "budgeted dispatch" not in message


def test_policy_rejects_duplicate_queues_without_budgets() -> None:
    with pytest.raises(
        QueueCapacityValidationError, match="subscribed queues must be unique"
    ) as exc_info:
        QueueCapacityPolicy.from_values(
            queues=["a", "b", "a", "b"],
            max_concurrency=4,
            reserved={},
            weights={},
        )
    message = str(exc_info.value)
    assert "duplicate queue(s): 'a', 'b'" in message
    assert "List each queue once." in message
    assert "budgeted dispatch" not in message


def test_policy_from_settings_rejects_duplicate_queues_without_budgets() -> None:
    settings = SimpleNamespace(
        queues=["default", "default"],
        max_concurrency=2,
        queue_concurrency_reserved={},
        queue_concurrency_weights={},
    )

    with pytest.raises(QueueCapacityValidationError, match=r"duplicate queue\(s\): 'default'"):
        QueueCapacityPolicy.from_settings(settings)


@pytest.mark.parametrize(
    ("bad_name", "detail"),
    [
        ("-bad", "the first character '-' is not allowed there"),
        ("a" * 256, "it exceeds 255 characters (got 256)"),
    ],
)
def test_policy_rejects_invalid_queue_names_with_canonical_detail(
    bad_name: str, detail: str
) -> None:
    with pytest.raises(
        QueueCapacityValidationError, match=r"queues\[0\]: invalid queue name"
    ) as exc_info:
        QueueCapacityPolicy.from_values(
            queues=[bad_name],
            max_concurrency=4,
            reserved={},
            weights={},
        )
    message = str(exc_info.value)
    assert detail in message
    if len(bad_name) > 64:
        assert bad_name not in message


@pytest.mark.parametrize(
    ("raw", "match"),
    [
        ("", "empty string"),
        ("   ", "empty string"),
        ("[1, 2]", "JSON object"),
        ("42", "JSON object"),
        ("{bad json", "valid JSON"),
        ('{"a": true}', "positive integer"),
        ('{"a": false}', "positive integer"),
        ('{"a": 0}', ">= 1"),
        ('{"a": -2}', ">= 1"),
        ('{"a": 1.5}', "positive integer"),
        ('{"a": "2"}', "positive integer"),
        ('{"a": NaN}', "invalid JSON constant"),
        ('{"a:b": 1}', "invalid queue name"),
    ],
    ids=[
        "empty",
        "whitespace",
        "array",
        "scalar",
        "malformed_json",
        "bool_true",
        "bool_false",
        "zero",
        "negative",
        "float",
        "string_int",
        "nan",
        "colon_queue_name",
    ],
)
def test_parse_queue_int_mapping_rejects_invalid_inputs(raw: str, match: str) -> None:
    with pytest.raises(QueueCapacityValidationError, match=match):
        parse_queue_int_mapping(raw, field_name="queue_concurrency_reserved")


def test_policy_rejects_unsubscribed_keys_duplicates_and_oversubscribed_reserved() -> None:
    with pytest.raises(QueueCapacityValidationError, match="unsubscribed"):
        QueueCapacityPolicy.from_values(
            queues=["a", "b"],
            max_concurrency=4,
            reserved={"c": 1},
            weights={},
        )

    with pytest.raises(QueueCapacityValidationError, match="unsubscribed"):
        QueueCapacityPolicy.from_values(
            queues=["a", "b"],
            max_concurrency=4,
            reserved={},
            weights={"c": 2},
        )

    with pytest.raises(QueueCapacityValidationError, match="duplicate"):
        QueueCapacityPolicy.from_values(
            queues=["a", "a"],
            max_concurrency=4,
            reserved={"a": 1},
            weights={},
        )

    with pytest.raises(QueueCapacityValidationError, match="exceeds max_concurrency"):
        QueueCapacityPolicy.from_values(
            queues=["a", "b"],
            max_concurrency=4,
            reserved={"a": 3, "b": 2},
            weights={},
        )


def test_policy_zero_elastic_slots_invariants() -> None:
    # E == 0 with every subscribed queue reserved and no weights -> valid.
    policy = QueueCapacityPolicy.from_values(
        queues=["a", "b"],
        max_concurrency=5,
        reserved={"a": 2, "b": 3},
        weights={},
    )
    assert policy is not None
    assert policy.elastic_slots == 0
    assert dict(policy.weights) == {}

    # E == 0 with an unreserved subscribed queue -> rejected (permanent starvation).
    with pytest.raises(QueueCapacityValidationError, match="permanently starved"):
        QueueCapacityPolicy.from_values(
            queues=["a", "b"],
            max_concurrency=3,
            reserved={"a": 3},
            weights={},
        )

    # E == 0 with explicit non-empty weights -> rejected as inert.
    with pytest.raises(QueueCapacityValidationError, match="inert"):
        QueueCapacityPolicy.from_values(
            queues=["a", "b"],
            max_concurrency=5,
            reserved={"a": 2, "b": 3},
            weights={"a": 2},
        )


# ── Workgroup TOML & CLI forwarding ────────────────────────────────────────


def test_workgroup_toml_defaults_wholesale_replace_and_cli_args_forwarding(tmp_path: Path) -> None:
    toml_path = tmp_path / "workgroup.toml"
    toml_path.write_text(
        f"""
actors = "{_REGISTRY_PATH}"

[defaults]
max_concurrency = 8
queues = ["critical", "default"]
queue_concurrency_reserved = {{ critical = 2 }}
queue_concurrency_weights = {{ critical = 3, default = 1 }}

[[workers]]
name = "inherits"

[[workers]]
name = "replaces"
queue_concurrency_reserved = {{ default = 1 }}
queue_concurrency_weights = {{}}

[[workers]]
name = "clears"
queues = ["bulk"]
queue_concurrency_reserved = {{}}
queue_concurrency_weights = {{}}
"""
    )

    cfg = WorkgroupConfig.from_toml(toml_path)
    assert cfg.unknown_config_keys == ()
    by_name = {w.name: w for w in cfg.workers}

    assert by_name["inherits"].queue_concurrency_reserved == {"critical": 2}
    assert by_name["inherits"].queue_concurrency_weights == {"critical": 3, "default": 1}

    # Worker-level map replaces defaults-level map wholesale (no per-key merge).
    assert by_name["replaces"].queue_concurrency_reserved == {"default": 1}
    assert by_name["replaces"].queue_concurrency_weights == {}

    # Explicit empty tables clear inherited defaults and STILL forward '{}' in cli_args.
    assert by_name["clears"].queue_concurrency_reserved == {}
    assert by_name["clears"].queue_concurrency_weights == {}

    clears_args = by_name["clears"].cli_args()
    assert "--queue-concurrency-reserved" in clears_args
    assert clears_args[clears_args.index("--queue-concurrency-reserved") + 1] == "{}"
    assert "--queue-concurrency-weights" in clears_args
    assert clears_args[clears_args.index("--queue-concurrency-weights") + 1] == "{}"

    inherits_args = by_name["inherits"].cli_args()
    assert (
        inherits_args[inherits_args.index("--queue-concurrency-reserved") + 1] == '{"critical":2}'
    )
    assert (
        inherits_args[inherits_args.index("--queue-concurrency-weights") + 1]
        == '{"critical":3,"default":1}'
    )


def test_workgroup_toml_rejects_invalid_capacity_policy(tmp_path: Path) -> None:
    toml_path = tmp_path / "bad.toml"
    toml_path.write_text(
        f"""
actors = "{_REGISTRY_PATH}"

[[workers]]
name = "bad"
queues = ["a", "b"]
max_concurrency = 4
queue_concurrency_reserved = {{ a = 4 }}
"""
    )

    with pytest.raises(ValueError, match="permanently starved"):
        WorkgroupConfig.from_toml(toml_path)


def test_worker_spec_default_cli_args_always_forwards_empty_json_maps() -> None:
    spec = WorkerSpec(name="plain", queues=["default"])
    args = spec.cli_args()
    assert args[args.index("--queue-concurrency-reserved") + 1] == "{}"
    assert args[args.index("--queue-concurrency-weights") + 1] == "{}"


def test_cli_worker_rejects_duplicate_queue_flags(monkeypatch: Any) -> None:
    monkeypatch.delenv("TASKQ_QUEUES", raising=False)
    result = runner.invoke(
        app,
        [
            "worker",
            "--actors",
            _REGISTRY_PATH,
            "--queues",
            "default",
            "--queues",
            "default",
        ],
    )
    assert result.exit_code == 1
    output = plain_cli_output(result.stderr)
    assert "subscribed queues must be unique" in output
    assert "duplicate queue(s): 'default'" in output
    assert "List each queue once." in output


def test_cli_worker_flags_override_ambient_env_and_validate(monkeypatch: Any) -> None:
    captured: list[WorkerSettings] = []

    def fake_worker_main(settings: WorkerSettings, **_kwargs: Any) -> int:
        captured.append(settings)
        return 0

    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)
    # Ambient env carries a policy for queue 'ambient_only'; child CLI passes '{}'
    # for a different queue 'bulk' and must succeed without inheriting ambient policy.
    monkeypatch.setenv("TASKQ_QUEUES", "ambient_only")
    monkeypatch.setenv("TASKQ_QUEUE_CONCURRENCY_RESERVED", '{"ambient_only": 2}')

    result = runner.invoke(
        app,
        [
            "worker",
            "--actors",
            _REGISTRY_PATH,
            "--queues",
            "bulk",
            "--max-concurrency",
            "6",
            "--queue-concurrency-reserved",
            "{}",
            "--queue-concurrency-weights",
            "{}",
        ],
    )
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert len(captured) == 1
    assert captured[0].queues == ["bulk"]
    assert captured[0].queue_concurrency_reserved == {}
    assert captured[0].queue_concurrency_weights == {}

    # CLI flags rejecting invalid post-override policy exit 1 cleanly.
    bad_result = runner.invoke(
        app,
        [
            "worker",
            "--actors",
            _REGISTRY_PATH,
            "--queues",
            "a",
            "--queues",
            "b",
            "--max-concurrency",
            "4",
            "--queue-concurrency-reserved",
            '{"a": 5}',
            "--queue-concurrency-weights",
            "{}",
        ],
    )
    assert bad_result.exit_code == 1
    assert "exceeds max_concurrency" in (
        plain_cli_output(bad_result.stderr) + str(bad_result.exception)
    )


# ── ActiveJobRegistry claim-time routing-queue occupancy ───────────────────


@pytest.mark.asyncio
async def test_active_job_registry_occupancy_tracks_routing_queue_not_ctx_queue() -> None:
    reg = ActiveJobRegistry()
    j1 = new_job_id()
    j2 = new_job_id()
    j3 = new_job_id()

    # Stage 1: queued entry carries routing_queue="target_q".
    reg.mark_enqueued(j1, claim_epoch=1, routing_queue="target_q")
    assert reg.occupancy_by_queue() == {"target_q": 1}

    # Stage 2: mark_claimed moves j1 from queued to intent without double counting.
    token1 = reg.mark_claimed(j1, claim_epoch=1, routing_queue="target_q")
    assert reg.occupancy_by_queue() == {"target_q": 1}

    # Stage 3: register absorbs intent and uses routing_queue, ignoring ctx.queue
    # (historical label "retired_q" after move_actor_queue).
    ctx1: JobContext[_Payload] = JobContext(
        job_id=j1,
        actor="moved_actor",
        queue="retired_q",
        attempt=2,
        claim_epoch=1,
        worker_id=new_uuid(),
        payload=_Payload(),
        jobs=SimpleNamespace(),  # type: ignore[arg-type]
        log=structlog.get_logger("test"),
    )
    task = asyncio.create_task(asyncio.sleep(10))
    try:
        entry1 = await reg.register(
            j1,
            task,
            ctx1,  # type: ignore[arg-type]
            routing_queue="target_q",
        )
        assert reg.occupancy_by_queue() == {"target_q": 1}
        assert "retired_q" not in reg.occupancy_by_queue()

        # Coexisting queued + intent + active across queues.
        reg.mark_enqueued(j2, claim_epoch=1, routing_queue="target_q")
        token3 = reg.mark_claimed(j3, claim_epoch=1, routing_queue="other_q")
        assert reg.occupancy_by_queue() == {"target_q": 2, "other_q": 1}

        reg.resolve_claim(j3, token3)
        assert reg.occupancy_by_queue() == {"target_q": 2}

        reg.resolve_claim(j1, token1)  # already absorbed by register
        await reg.deregister(j1, entry1)
        assert reg.occupancy_by_queue() == {"target_q": 1}
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_active_job_registry_enforces_routing_queue_conservation_and_snapshot_immutability() -> (
    None
):
    """Explicit empty routing_queue is rejected immediately; omitted routing_queue
    fails loudly at occupancy_by_queue() while held; snapshots remain immutable
    and isolated across mutations; and occupancy totals always equal queued +
    intent + active across a full mixed lifecycle."""
    reg = ActiveJobRegistry()

    def _assert_conserved() -> None:
        snap = reg.occupancy_by_queue()
        assert sum(snap.values()) == len(reg.queued_ids()) + reg.intent_count() + reg.count()

    # 1. Explicit empty string is rejected on all three mutation entry points.
    bad_id = new_job_id()
    with pytest.raises(ValueError, match="routing_queue"):
        reg.mark_enqueued(bad_id, claim_epoch=1, routing_queue="")
    with pytest.raises(ValueError, match="routing_queue"):
        reg.mark_claimed(bad_id, claim_epoch=1, routing_queue="")

    bad_ctx: JobContext[_Payload] = JobContext(
        job_id=bad_id,
        actor="act",
        queue="default",
        attempt=1,
        claim_epoch=1,
        worker_id=new_uuid(),
        payload=_Payload(),
        jobs=SimpleNamespace(),  # type: ignore[arg-type]
        log=structlog.get_logger("test"),
    )
    bad_task = asyncio.create_task(asyncio.sleep(10))
    try:
        with pytest.raises(ValueError, match="routing_queue"):
            await reg.register(
                bad_id,
                bad_task,
                bad_ctx,  # type: ignore[arg-type]
                routing_queue="",
            )

        # 2. Omitted routing_queue (None) fails loudly at the occupancy boundary
        #    while held, and recovers once released.
        unattr_id = new_job_id()
        unattr_token = reg.mark_claimed(unattr_id, claim_epoch=1)
        with pytest.raises(RuntimeError, match="without a routing_queue"):
            reg.occupancy_by_queue()
        reg.resolve_claim(unattr_id, unattr_token)
        assert reg.occupancy_by_queue() == {}

        # 3. Deterministic snapshot immutability and mixed-lifecycle conservation.
        s0 = reg.occupancy_by_queue()
        assert s0 == {}
        with pytest.raises(TypeError):
            cast("dict[str, int]", s0)["critical"] = 99

        j1, j2, j3, j4 = new_job_id(), new_job_id(), new_job_id(), new_job_id()
        reg.mark_enqueued(j1, claim_epoch=1, routing_queue="critical")
        s1 = reg.occupancy_by_queue()
        assert s0 == {}
        assert s1 == {"critical": 1}
        _assert_conserved()

        # mark_claimed inherits routing_queue from queued entry when omitted.
        token1 = reg.mark_claimed(j1, claim_epoch=1)
        reg.mark_enqueued(j2, claim_epoch=1, routing_queue="critical")
        token3 = reg.mark_claimed(j3, claim_epoch=1, routing_queue="default")
        s2 = reg.occupancy_by_queue()
        assert s1 == {"critical": 1}
        assert s2 == {"critical": 2, "default": 1}
        _assert_conserved()

        # register inherits routing_queue from absorbed intent; j4 registered directly.
        ctx1: JobContext[_Payload] = JobContext(
            job_id=j1,
            actor="act",
            queue="retired",
            attempt=1,
            claim_epoch=1,
            worker_id=new_uuid(),
            payload=_Payload(),
            jobs=SimpleNamespace(),  # type: ignore[arg-type]
            log=structlog.get_logger("test"),
        )
        entry1 = await reg.register(
            j1,
            bad_task,
            ctx1,  # type: ignore[arg-type]
        )
        ctx4: JobContext[_Payload] = JobContext(
            job_id=j4,
            actor="act",
            queue="bulk",
            attempt=1,
            claim_epoch=1,
            worker_id=new_uuid(),
            payload=_Payload(),
            jobs=SimpleNamespace(),  # type: ignore[arg-type]
            log=structlog.get_logger("test"),
        )
        entry4 = await reg.register(
            j4,
            bad_task,
            ctx4,  # type: ignore[arg-type]
            routing_queue="bulk",
        )
        s3 = reg.occupancy_by_queue()
        assert s2 == {"critical": 2, "default": 1}
        assert s3 == {"critical": 2, "default": 1, "bulk": 1}
        _assert_conserved()

        # Releasing claims and deregistering updates fresh snapshots without
        # mutating any previously captured snapshot.
        reg.resolve_claim(j1, token1)  # absorbed by register
        reg.resolve_claim(j3, token3)
        await reg.deregister(j1, entry1)
        await reg.deregister(j4, entry4)
        token2 = reg.mark_claimed(j2, claim_epoch=1, routing_queue="critical")
        reg.resolve_claim(j2, token2)
        s4 = reg.occupancy_by_queue()
        assert s3 == {"critical": 2, "default": 1, "bulk": 1}
        assert s4 == {}
        _assert_conserved()
    finally:
        bad_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await bad_task


# ── QueueWakeSignal semantics ──────────────────────────────────────────────


def test_queue_wake_signal_targeted_vs_broadcast_and_atomic_consume() -> None:
    sig = QueueWakeSignal()
    assert isinstance(sig, asyncio.Event)
    assert not sig.is_set()

    sig.notify_queue("orders")
    sig.notify_queue("billing")
    assert sig.is_set()
    wake_all, queues = sig.consume()
    assert wake_all is False
    assert queues == frozenset({"orders", "billing"})
    assert not sig.is_set()
    assert sig.consume() == (False, frozenset())

    # Empty payload or bare set() upgrades to wake_all=True.
    sig.notify_queue("orders")
    sig.notify_queue("")
    wake_all, queues = sig.consume()
    assert wake_all is True
    assert queues == frozenset()

    sig.set()
    wake_all, queues = sig.consume()
    assert wake_all is True
    assert queues == frozenset()


# ── Boot-time zero-extra-query capacity diagnostics ────────────────────────


def test_boot_diagnostics_warn_only_when_configured_reserved_exceeds_fleet_cap(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    @actor(name="crit_actor", queue="critical")
    async def _crit(payload: _Payload) -> None:
        del payload

    @actor(name="bulk_actor", queue="bulk")
    async def _bulk(payload: _Payload) -> None:
        del payload

    @actor(name="report_actor", queue="report")
    async def _report(payload: _Payload) -> None:
        del payload

    @actor(name="cleanup_actor", queue="cleanup")
    async def _cleanup(payload: _Payload) -> None:
        del payload

    now = datetime.now(UTC).isoformat()
    stored_rows = {
        "crit_actor": ActorConfigRow("crit_actor", None, None, "critical", None, {}, now),
        "bulk_actor": ActorConfigRow("bulk_actor", None, None, "bulk", None, {}, now),
        "report_actor": ActorConfigRow("report_actor", None, None, "report", None, {}, now),
        "cleanup_actor": ActorConfigRow("cleanup_actor", None, None, "cleanup", None, {}, now),
    }

    # 1. Configured reserved (5) exceeds fleet-wide queues.max_concurrent (3) -> warns.
    settings_exceeds = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": "critical,bulk",
            "TASKQ_MAX_CONCURRENCY": "8",
            "TASKQ_QUEUE_CONCURRENCY_RESERVED": '{"critical": 5}',
        }
    )
    queue_rows_capped = {
        "critical": QueueRow("critical", "strict_fifo", 3, None),
        "bulk": QueueRow("bulk", "strict_fifo", None, None),
    }
    _emit_resolved_capacity_startup_lines(
        settings_exceeds,
        {"crit_actor": _crit, "bulk_actor": _bulk},
        stored_rows=stored_rows,
        queue_rows=queue_rows_capped,
        log=structlog.get_logger("test.startup"),
        capacity_policy=QueueCapacityPolicy.from_settings(settings_exceeds),
    )

    exceeds = [
        e for e in structlog_capture if e["event"] == "worker-queue-reserved-exceeds-fleet-cap"
    ]
    assert len(exceeds) == 1
    assert exceeds[0]["queue"] == "critical"
    assert exceeds[0]["reserved"] == 5
    assert exceeds[0]["fleet_cap"] == 3
    assert [e for e in structlog_capture if e["log_level"] == "warning"] == exceeds

    # 2. Default unconfigured multi-queue worker -> zero capacity warnings.
    structlog_capture.clear()
    settings_default = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": "critical,bulk",
            "TASKQ_MAX_CONCURRENCY": "8",
        }
    )
    queue_rows_uncapped = {
        "critical": QueueRow("critical", "strict_fifo", None, None),
        "bulk": QueueRow("bulk", "strict_fifo", None, None),
        "report": QueueRow("report", "strict_fifo", None, None),
        "cleanup": QueueRow("cleanup", "strict_fifo", None, None),
    }
    _emit_resolved_capacity_startup_lines(
        settings_default,
        {"crit_actor": _crit, "bulk_actor": _bulk},
        stored_rows=stored_rows,
        queue_rows=queue_rows_uncapped,
        log=structlog.get_logger("test.startup"),
        capacity_policy=None,
    )
    assert [e for e in structlog_capture if e["log_level"] == "warning"] == []

    # 3. Healthy DRR-budgeted multi-queue worker with unreserved peers -> zero warnings.
    structlog_capture.clear()
    settings_drr = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": "critical,report,cleanup",
            "TASKQ_MAX_CONCURRENCY": "6",
            "TASKQ_QUEUE_CONCURRENCY_RESERVED": '{"critical": 2}',
            "TASKQ_QUEUE_CONCURRENCY_WEIGHTS": '{"critical": 2, "report": 2, "cleanup": 1}',
        }
    )
    _emit_resolved_capacity_startup_lines(
        settings_drr,
        {"crit_actor": _crit, "report_actor": _report, "cleanup_actor": _cleanup},
        stored_rows=stored_rows,
        queue_rows=queue_rows_uncapped,
        log=structlog.get_logger("test.startup"),
        capacity_policy=QueueCapacityPolicy.from_settings(settings_drr),
    )
    assert [e for e in structlog_capture if e["log_level"] == "warning"] == []

    # 4. Never re-validates mutated settings when capacity_policy=None (never raises).
    structlog_capture.clear()
    settings_mutated = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": "critical",
            "TASKQ_MAX_CONCURRENCY": "4",
        }
    )
    settings_mutated.queue_concurrency_reserved = {"not_subscribed": 1}
    _emit_resolved_capacity_startup_lines(
        settings_mutated,
        {"crit_actor": _crit},
        stored_rows=stored_rows,
        queue_rows=queue_rows_uncapped,
        log=structlog.get_logger("test.startup"),
        capacity_policy=None,
    )
    assert [e for e in structlog_capture if e["log_level"] == "warning"] == []


# ── Worker boot guard & non-worker CLI isolation ───────────────────────────


@pytest.mark.asyncio
async def test_worker_boot_guard_rejects_mutated_invalid_policy_before_opening_deps_and_logs_configured(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    # 1. Valid settings mutated post-load into an invalid capacity policy must be
    #    refused before open_worker_deps opens any pool or registers a worker row.
    mutated = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": "critical,default",
            "TASKQ_MAX_CONCURRENCY": "6",
        }
    )
    mutated.queue_concurrency_reserved = {"unsubscribed_queue": 2}

    open_deps_called = False

    def _forbid_open_worker_deps(*_args: Any, **_kwargs: Any) -> Any:
        nonlocal open_deps_called
        open_deps_called = True
        raise AssertionError("open_worker_deps must not run when capacity policy is invalid")

    monkeypatch.setattr("taskq.worker._bootstrap.open_worker_deps", _forbid_open_worker_deps)

    with pytest.raises(QueueCapacityValidationError, match="unsubscribed"):
        await _main(mutated, actor_registry=dict(_REGISTRY))
    assert not open_deps_called

    # 2. Valid configured policy emits worker-queue-capacity-configured with C, R, E.
    structlog_capture.clear()
    valid = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": "critical,default",
            "TASKQ_MAX_CONCURRENCY": "8",
            "TASKQ_QUEUE_CONCURRENCY_RESERVED": '{"critical": 3}',
            "TASKQ_QUEUE_CONCURRENCY_WEIGHTS": '{"critical": 2, "default": 1}',
        }
    )
    _bootstrap_guards_and_registries(valid, dict(_REGISTRY), None, None, None)

    configured = [e for e in structlog_capture if e["event"] == "worker-queue-capacity-configured"]
    assert len(configured) == 1
    assert configured[0]["max_concurrency"] == 8
    assert configured[0]["reserved_slots"] == 3
    assert configured[0]["elastic_slots"] == 5
    assert configured[0]["reserved"] == {"critical": 3, "default": 0}
    assert configured[0]["weights"] == {"critical": 2, "default": 1}


def test_non_worker_commands_ignore_worker_only_queue_capacity_maps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Deployment shares TASKQ_QUEUE_CONCURRENCY_RESERVED for a queue supplied only
    # via `taskq worker --queues critical`, while default TASKQ_QUEUES is "default".
    monkeypatch.delenv("TASKQ_QUEUES", raising=False)
    monkeypatch.setenv("TASKQ_QUEUE_CONCURRENCY_RESERVED", '{"critical": 2}')
    monkeypatch.setenv("TASKQ_QUEUE_CONCURRENCY_WEIGHTS", '{"critical": 3}')
    monkeypatch.setenv("TASKQ_TIMESCALEDB_HYPERTABLES", "true")

    # Worker settings load still fails closed when TASKQ_QUEUES excludes 'critical'.
    with pytest.raises(DotEnvModelError, match="unsubscribed"):
        WorkerSettings.load()

    # Non-worker migration settings load ignores worker-only capacity maps while
    # preserving non-worker settings such as timescaledb_hypertables.
    migrate_settings = load_cli_settings(
        WorkerSettings,
        field_names=SETTINGS_FIELDS_WITHOUT_QUEUE_CAPACITY_MAPS,
    )
    assert migrate_settings.queue_concurrency_reserved == {}
    assert migrate_settings.queue_concurrency_weights == {}
    assert migrate_settings.timescaledb_hypertables is True

    # `taskq doctor` succeeds and receives clean empty capacity maps.
    captured_doctor_settings: list[WorkerSettings] = []

    async def _fake_doctor_run(
        settings: WorkerSettings,
        _registry: Any,
        _platform_grace: float | None,
        *,
        pg_provider: Any = None,
    ) -> None:
        del pg_provider
        captured_doctor_settings.append(settings)

    monkeypatch.setattr("taskq.cli.doctor_mod.run", _fake_doctor_run)

    result = runner.invoke(app, ["doctor", "--actors", _REGISTRY_PATH])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert len(captured_doctor_settings) == 1
    assert captured_doctor_settings[0].queue_concurrency_reserved == {}
    assert captured_doctor_settings[0].queue_concurrency_weights == {}

    # `taskq health live|ready|metrics` each load with non-worker field_names
    # and succeed without raising a worker-only settings ValidationError.
    captured_health_calls: list[tuple[str, WorkerSettings]] = []

    async def _fake_health_request(settings: WorkerSettings, path: str) -> int:
        captured_health_calls.append((path, settings))
        return 0

    monkeypatch.setattr("taskq.cli._health_request", _fake_health_request)

    for subcommand, expected_path in (
        ("live", "/live"),
        ("ready", "/ready"),
        ("metrics", "/metrics"),
    ):
        health_result = runner.invoke(app, ["health", subcommand])
        assert health_result.exit_code == 0, (
            f"health {subcommand} failed: {health_result.output} {health_result.stderr}"
        )
        assert captured_health_calls[-1][0] == expected_path
        assert captured_health_calls[-1][1].queue_concurrency_reserved == {}
        assert captured_health_calls[-1][1].queue_concurrency_weights == {}

    # Non-worker commands also neither read nor validate ambient TASKQ_QUEUES:
    # a duplicate list fails worker load, while non-worker loads ignore it and
    # keep the default queue selection.
    monkeypatch.setenv("TASKQ_QUEUES", "default,default")
    with pytest.raises(DotEnvModelError, match="subscribed queues must be unique"):
        WorkerSettings.load()

    duplicate_env_settings = load_cli_settings(
        WorkerSettings,
        field_names=SETTINGS_FIELDS_WITHOUT_QUEUE_CAPACITY_MAPS,
    )
    assert duplicate_env_settings.queues == ["default"]

    captured_doctor_settings.clear()
    result = runner.invoke(app, ["doctor", "--actors", _REGISTRY_PATH])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert len(captured_doctor_settings) == 1
    assert captured_doctor_settings[0].queues == ["default"]

    captured_health_calls.clear()
    health_result = runner.invoke(app, ["health", "live"])
    assert health_result.exit_code == 0, (
        f"health live failed: {health_result.output} {health_result.stderr}"
    )
    assert len(captured_health_calls) == 1
    assert captured_health_calls[0][1].queues == ["default"]


@pytest.mark.asyncio
async def test_worker_main_registers_and_tears_down_queue_capacity_gauge_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real worker `_main` installs `set_worker_queue_capacity_source` against
    `deps.active_jobs` and clears it to `None` when `deps._exit_stack` unwinds."""
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": "critical,default",
            "TASKQ_MAX_CONCURRENCY": "6",
            "TASKQ_QUEUE_CONCURRENCY_RESERVED": '{"critical": 2}',
            "TASKQ_QUEUE_CONCURRENCY_WEIGHTS": '{"critical": 1, "default": 1}',
        }
    )
    reg = ActiveJobRegistry()
    reg.mark_enqueued(new_job_id(), claim_epoch=1, routing_queue="critical")

    observed_during_boot: dict[str, list[Any]] = {}

    @asynccontextmanager
    async def _fake_open_worker_deps(
        _settings: WorkerSettings,
        *,
        connections: Any = None,
    ) -> AsyncGenerator[Any, None]:
        del connections
        async with AsyncExitStack() as stack:
            yield SimpleNamespace(active_jobs=reg, _exit_stack=stack)

    async def _inspect_then_stop(_deps: Any, _settings: WorkerSettings) -> None:
        observed_during_boot["reserved"] = list(otel_mod._observe_worker_queue_reserved_slots(None))  # pyright: ignore[reportPrivateUsage]  # Why: verifies live gauge observations are wired through _main's registration.
        observed_during_boot["elastic"] = list(
            otel_mod._observe_worker_queue_elastic_occupancy(None)  # pyright: ignore[reportPrivateUsage]
        )
        raise RuntimeError("stop-after-gauge-registration")

    monkeypatch.setattr("taskq.worker._bootstrap.open_worker_deps", _fake_open_worker_deps)
    monkeypatch.setattr(
        "taskq.worker._bootstrap._refuse_boot_on_pending_migrations",
        _inspect_then_stop,
    )

    with pytest.raises(RuntimeError, match="stop-after-gauge-registration"):
        await _main(settings, actor_registry=dict(_REGISTRY))

    # During boot, the registered source produced live series for the configured policy.
    reserved_map = {
        (obs.attributes["queue"], obs.attributes["state"]): obs.value
        for obs in observed_during_boot["reserved"]
    }
    elastic_map = {obs.attributes["queue"]: obs.value for obs in observed_during_boot["elastic"]}
    assert reserved_map == {("critical", "used"): 1, ("critical", "free"): 1}
    assert elastic_map == {"critical": 0, "default": 0}

    # After _exit_stack unwinds, the process-global source is cleared to None.
    assert otel_mod._worker_queue_capacity_source is None  # pyright: ignore[reportPrivateUsage]  # Why: pins exit-stack teardown of the process-global gauge source.
    assert list(otel_mod._observe_worker_queue_reserved_slots(None)) == []  # pyright: ignore[reportPrivateUsage]
    assert list(otel_mod._observe_worker_queue_elastic_occupancy(None)) == []  # pyright: ignore[reportPrivateUsage]


# ── Concurrent cross-thread occupancy scrapes & gauge error visibility ─────


def test_occupancy_gauges_survive_concurrent_scrape_threads() -> None:
    reg = ActiveJobRegistry()
    policy = QueueCapacityPolicy.from_values(
        queues=["critical", "default"],
        max_concurrency=32,
        reserved={"critical": 16},
        weights={"critical": 1, "default": 1},
    )
    assert policy is not None
    ids = [new_job_id() for _ in range(16)]
    for job_id in ids:
        reg.mark_enqueued(job_id, claim_epoch=1, routing_queue="critical")

    stop = threading.Event()
    writer_errors: list[BaseException] = []
    registry_errors: list[BaseException] = []
    callback_errors: list[BaseException] = []
    scrape_count = 0

    def _scrape_registry() -> None:
        try:
            while not stop.is_set():
                snapshot = reg.occupancy_by_queue()
                for _q, _count in snapshot.items():
                    pass
        except BaseException as exc:
            registry_errors.append(exc)

    def _scrape_gauges() -> None:
        nonlocal scrape_count
        try:
            while not stop.is_set():
                list(otel_mod._observe_worker_queue_reserved_slots(None))  # pyright: ignore[reportPrivateUsage]  # Why: exercises the OTel reader-thread callback directly under concurrent mutation.
                list(otel_mod._observe_worker_queue_elastic_occupancy(None))  # pyright: ignore[reportPrivateUsage]  # Why: exercises the OTel reader-thread callback directly under concurrent mutation.
                scrape_count += 1
        except BaseException as exc:
            callback_errors.append(exc)

    def _mutate() -> None:
        # Single writer matching the worker's event loop across 1,500 full cycles.
        try:
            for _ in range(1500):
                for job_id in ids:
                    reg.mark_enqueued(job_id, claim_epoch=1, routing_queue="critical")
                    token = reg.mark_claimed(job_id, claim_epoch=1, routing_queue="critical")
                    reg.resolve_claim(job_id, token)
        except BaseException as exc:
            writer_errors.append(exc)

    reader_threads = [
        threading.Thread(target=_scrape_registry),
        threading.Thread(target=_scrape_gauges),
    ]
    writer = threading.Thread(target=_mutate)
    set_worker_queue_capacity_source(reg, policy)
    try:
        for thread in reader_threads:
            thread.start()
        writer.start()
        writer.join(timeout=15)
        writer_alive = writer.is_alive()
    finally:
        stop.set()
        for thread in reader_threads:
            if thread.is_alive():
                thread.join(timeout=10)
        set_worker_queue_capacity_source(None, None)

    assert not writer_alive, "writer thread did not finish in time"
    assert all(not thread.is_alive() for thread in reader_threads), (
        "reader thread did not finish in time"
    )
    assert not writer_errors, f"writer thread raised: {writer_errors[:3]}"
    assert not callback_errors, f"gauge callback raised: {callback_errors[:3]}"
    assert not registry_errors, f"occupancy_by_queue raised: {registry_errors[:3]}"
    assert scrape_count > 0


def test_occupancy_gauge_callbacks_log_source_failure_instead_of_swallowing(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    policy = QueueCapacityPolicy.from_values(
        queues=["critical", "default"],
        max_concurrency=4,
        reserved={"critical": 2},
        weights={"critical": 1, "default": 1},
    )
    assert policy is not None

    class _BrokenOccupancySource:
        def occupancy_by_queue(self) -> dict[str, int]:
            raise RuntimeError("broken occupancy source")

    set_worker_queue_capacity_source(_BrokenOccupancySource(), policy)
    try:
        assert list(otel_mod._observe_worker_queue_reserved_slots(None)) == []  # pyright: ignore[reportPrivateUsage]  # Why: verifies failure visibility on the observable gauge callback.
        assert list(otel_mod._observe_worker_queue_elastic_occupancy(None)) == []  # pyright: ignore[reportPrivateUsage]  # Why: verifies failure visibility on the observable gauge callback.
    finally:
        set_worker_queue_capacity_source(None, None)

    failures = [e for e in structlog_capture if e["event"] == "otel-gauge-observe-failed"]
    assert {e["instrument_name"] for e in failures} == {
        "taskq.worker.queue_reserved_slots",
        "taskq.worker.queue_elastic_occupancy",
    }
    assert all(e["error_type"] == "RuntimeError" for e in failures)


# ── Bounded queue-labeled OTel metrics ─────────────────────────────────────


def test_budgeted_dispatch_otel_metrics_and_cardinality_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    set_otel_enabled(True)
    reader = setup_meter(monkeypatch)
    reg = ActiveJobRegistry()
    policy = QueueCapacityPolicy.from_values(
        queues=["critical", "default"],
        max_concurrency=6,
        reserved={"critical": 2},
        weights={"critical": 2, "default": 1},
    )
    assert policy is not None

    # 3 jobs on critical (2 reserved + 1 elastic), 1 job on default (1 elastic).
    for _ in range(3):
        reg.mark_enqueued(new_job_id(), claim_epoch=1, routing_queue="critical")
    reg.mark_enqueued(new_job_id(), claim_epoch=1, routing_queue="default")

    def _point_value(name: str, attrs: dict[str, str]) -> int:
        matches = [
            int(p.value)
            for p in counter_data_points(reader, name)
            if dict(p.attributes or {}) == attrs
        ]
        assert len(matches) == 1, f"expected 1 point for {name}{attrs}, got {matches}"
        return matches[0]

    set_worker_queue_capacity_source(reg, policy)
    try:
        assert (
            _point_value(
                "taskq.worker.queue_reserved_slots",
                {"queue": "critical", "state": "used"},
            )
            == 2
        )
        assert (
            _point_value(
                "taskq.worker.queue_reserved_slots",
                {"queue": "critical", "state": "free"},
            )
            == 0
        )
        assert (
            _point_value(
                "taskq.worker.queue_elastic_occupancy",
                {"queue": "critical"},
            )
            == 1
        )
        assert (
            _point_value(
                "taskq.worker.queue_elastic_occupancy",
                {"queue": "default"},
            )
            == 1
        )

        record_worker_queue_claims("critical", tranche="reserved", count=2)
        record_worker_queue_claims("critical", tranche="elastic", count=1)
        record_budgeted_dispatch_duration(0.015)
        record_budgeted_dispatch_failure(stage="pass1")

        assert (
            _point_value(
                "taskq.worker.queue_claims",
                {"queue": "critical", "tranche": "reserved"},
            )
            == 2
        )
        assert (
            _point_value(
                "taskq.worker.queue_claims",
                {"queue": "critical", "tranche": "elastic"},
            )
            == 1
        )
        assert (
            _point_value(
                "taskq.dispatch.budgeted_round_failures",
                {"stage": "pass1"},
            )
            == 1
        )
        hist = histogram_points(reader, "taskq.dispatch.budgeted_round_duration")
        assert sum(p.count for p in hist) >= 1

        # Verify queue label cardinality cap collapses overflow queues to '_other_'.
        saved_labels = set(otel_mod._queue_label_values)
        try:
            otel_mod._queue_label_values.clear()
            for i in range(otel_mod._MAX_QUEUE_LABEL_VALUES + 5):
                record_worker_queue_claims(f"q_{i}", tranche="elastic", count=1)
            assert (
                _point_value(
                    "taskq.worker.queue_claims",
                    {"queue": "_other_", "tranche": "elastic"},
                )
                == 5
            )
        finally:
            otel_mod._queue_label_values.clear()
            otel_mod._queue_label_values.update(saved_labels)
    finally:
        set_worker_queue_capacity_source(None, None)
