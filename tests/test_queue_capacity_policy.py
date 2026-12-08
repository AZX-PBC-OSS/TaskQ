"""Unit tests for queue capacity policy validation, workgroup/CLI config,
routing-queue occupancy, wake signals, boot diagnostics, and OTel metrics."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from typing import Any

import pytest
import structlog
from dotenvmodel import DotEnvModelError
from pydantic import BaseModel
from typer.testing import CliRunner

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
from taskq.settings import WorkerSettings
from taskq.testing.assertions import plain_cli_output
from taskq.testing.otel import counter_data_points, histogram_points, setup_meter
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
    assert "exceeds max_concurrency" in plain_cli_output(bad_result.stderr)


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


def test_boot_diagnostics_warn_on_reserved_exceeding_fleet_cap_and_starvation_risk(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": "critical,bulk",
            "TASKQ_MAX_CONCURRENCY": "8",
            "TASKQ_QUEUE_CONCURRENCY_RESERVED": '{"critical": 5}',
        }
    )

    @actor(name="crit_actor", queue="critical")
    async def _crit(payload: _Payload) -> None:
        del payload

    @actor(name="bulk_actor", queue="bulk")
    async def _bulk(payload: _Payload) -> None:
        del payload

    now = datetime.now(UTC).isoformat()
    stored_rows = {
        "crit_actor": ActorConfigRow("crit_actor", None, None, "critical", None, {}, now),
        "bulk_actor": ActorConfigRow("bulk_actor", None, None, "bulk", None, {}, now),
    }
    # critical has fleet cap 3 (< reserved 5), bulk has no fleet cap and no reservation.
    # For bulk: peer critical has cap 3 -> local floor = 8 - 3 = 5 > 0 (no starvation warning).
    queue_rows = {
        "critical": QueueRow("critical", "strict_fifo", 3, None),
        "bulk": QueueRow("bulk", "strict_fifo", None, None),
    }
    _emit_resolved_capacity_startup_lines(
        settings,
        {"crit_actor": _crit, "bulk_actor": _bulk},
        stored_rows=stored_rows,
        queue_rows=queue_rows,
        log=structlog.get_logger("test.startup"),
    )

    exceeds = [
        e for e in structlog_capture if e["event"] == "worker-queue-reserved-exceeds-fleet-cap"
    ]
    assert len(exceeds) == 1
    assert exceeds[0]["queue"] == "critical"
    assert exceeds[0]["reserved"] == 5
    assert exceeds[0]["fleet_cap"] == 3
    assert not [
        e for e in structlog_capture if e["event"] == "worker-queue-capacity-starvation-risk"
    ]

    # Now critical is uncapped: bulk is unreserved and peer critical can take all 8 slots ->
    # local floor = 8 - 8 = 0 <= 0 -> starvation warning fires for bulk (not for reserved critical).
    structlog_capture.clear()
    queue_rows_uncapped = {
        "critical": QueueRow("critical", "strict_fifo", None, None),
        "bulk": QueueRow("bulk", "strict_fifo", None, None),
    }
    _emit_resolved_capacity_startup_lines(
        settings,
        {"crit_actor": _crit, "bulk_actor": _bulk},
        stored_rows=stored_rows,
        queue_rows=queue_rows_uncapped,
        log=structlog.get_logger("test.startup"),
    )
    starvation = [
        e for e in structlog_capture if e["event"] == "worker-queue-capacity-starvation-risk"
    ]
    assert len(starvation) == 1
    assert starvation[0]["queue"] == "bulk"
    assert starvation[0]["local_floor"] == 0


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
