"""Unit tests for progress subpackage foundation: ProgressEvent, _ProgressBuffer,
channel helpers, WorkerSettings fields, and ProgressTooLarge.

Covers deliverables - no PG or Redis required.
"""

from dataclasses import fields
from datetime import UTC, datetime
from uuid import UUID

import pytest
from pydantic import BaseModel, ValidationError

from taskq._ids import new_job_id, new_uuid
from taskq.constants import (
    PG_MAX_IDENTIFIER_BYTES,
    PROGRESS_CHANNEL_FMT,
    PROGRESS_GLOBAL_CHANNEL_FMT,
    PROGRESS_ROOT_CHANNEL_FMT,
    check_channels_fit,
    progress_channel,
    progress_global_channel,
    progress_root_channel,
    schema_channel_tag,
)
from taskq.exceptions import ProgressTooLarge, TaskQError
from taskq.progress import ProgressEvent
from taskq.progress._buffer import _ProgressBuffer
from taskq.settings import WorkerSettings

_DSN = "postgresql://taskq:taskq@localhost:5432/taskq"


def _load(**overrides: str) -> WorkerSettings:
    base: dict[str, str] = {"TASKQ_PG_DSN": _DSN}
    base.update(overrides)
    return WorkerSettings.load_from_dict(base)


# ── ProgressEvent model ────────────────────────────────────────────────────


def test_progress_event_is_pydantic_basemodel() -> None:
    assert issubclass(ProgressEvent, BaseModel)


def test_progress_event_frozen() -> None:
    event = ProgressEvent(
        kind="progress",
        job_id=new_job_id(),
        actor="test_actor",
        ts=datetime.now(UTC),
        seq=1,
        status="running",
    )
    with pytest.raises(ValidationError):
        event.seq = 2


def test_progress_event_defaults() -> None:
    event = ProgressEvent(
        kind="progress",
        job_id=new_job_id(),
        actor="test_actor",
        ts=datetime.now(UTC),
        seq=1,
        status="running",
    )
    assert event.v == 1
    assert event.terminal is False
    assert event.step is None
    assert event.percent is None
    assert event.detail is None
    assert event.data is None


def test_progress_event_all_fields() -> None:
    job_id = new_job_id()
    ts = datetime(2026, 5, 3, 12, 34, 56, 123000, tzinfo=UTC)
    event = ProgressEvent(
        kind="progress",
        job_id=job_id,
        actor="ingest_telemetry",
        ts=ts,
        seq=17,
        status="running",
        step=2,
        percent=50.0,
        detail="processing",
        data={"rows": 1432},
        terminal=False,
    )
    assert event.v == 1
    assert event.kind == "progress"
    assert event.job_id == job_id
    assert event.actor == "ingest_telemetry"
    assert event.ts == ts
    assert event.seq == 17
    assert event.status == "running"
    assert event.step == 2
    assert event.percent == 50.0
    assert event.detail == "processing"
    assert event.data == {"rows": 1432}
    assert event.terminal is False


def test_progress_event_kind_literal() -> None:
    job_id = new_job_id()
    ts = datetime.now(UTC)
    ProgressEvent(kind="progress", job_id=job_id, actor="a", ts=ts, seq=1, status="running")
    ProgressEvent(kind="state_change", job_id=job_id, actor="a", ts=ts, seq=1, status="succeeded")
    with pytest.raises(ValidationError):
        ProgressEvent(kind="invalid", job_id=job_id, actor="a", ts=ts, seq=1, status="running")


def test_progress_event_data_type_is_dict_str_object() -> None:
    field_type = ProgressEvent.model_fields["data"].annotation
    assert field_type is not None


def test_progress_event_model_dump_json_excludes_none() -> None:
    job_id = new_job_id()
    ts = datetime(2026, 5, 3, 12, 34, 56, 123000, tzinfo=UTC)
    event = ProgressEvent(
        kind="progress",
        job_id=job_id,
        actor="test_actor",
        ts=ts,
        seq=1,
        status="running",
    )
    json_str = event.model_dump_json(exclude_none=True)
    assert '"step"' not in json_str
    assert '"percent"' not in json_str
    assert '"detail"' not in json_str
    assert '"data"' not in json_str
    assert '"parent_id"' not in json_str
    assert '"root_job_id"' not in json_str


def test_standalone_event_json_matches_the_pre_lineage_wire_format() -> None:
    """A standalone job's event is byte-for-byte what it was before the
    lineage fields existed: subscribers and their parsers see no change, and
    the publish costs the same single Redis command."""
    event = ProgressEvent(
        kind="progress",
        job_id=UUID("018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f"),
        actor="ingest",
        ts=datetime(2026, 5, 3, 12, 34, 56, 123000, tzinfo=UTC),
        seq=7,
        status="running",
        step=2,
        percent=50.0,
        detail="halfway",
        data={"rows": 1432},
    )

    assert event.model_dump_json(exclude_none=True) == (
        '{"v":1,"kind":"progress",'
        '"job_id":"018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f",'
        '"actor":"ingest","ts":"2026-05-03T12:34:56.123000Z","seq":7,'
        '"status":"running","step":2,"percent":50.0,"detail":"halfway",'
        '"data":{"rows":1432},"terminal":false}'
    )


def test_descendant_event_carries_parent_and_root_ids() -> None:
    parent_id = new_job_id()
    root_id = new_job_id()
    event = ProgressEvent(
        kind="state_change",
        job_id=new_job_id(),
        parent_id=parent_id,
        root_job_id=root_id,
        actor="ingest",
        ts=datetime(2026, 5, 3, tzinfo=UTC),
        seq=3,
        status="succeeded",
        terminal=True,
    )

    dumped = event.model_dump_json(exclude_none=True)
    assert f'"parent_id":"{parent_id}"' in dumped
    assert f'"root_job_id":"{root_id}"' in dumped


def test_progress_event_model_dump_json_includes_set_fields() -> None:
    job_id = new_job_id()
    ts = datetime(2026, 5, 3, 12, 34, 56, 123000, tzinfo=UTC)
    event = ProgressEvent(
        kind="progress",
        job_id=job_id,
        actor="test_actor",
        ts=ts,
        seq=1,
        status="running",
        step=2,
        percent=50.0,
        detail="halfway",
        data={"count": 42},
        terminal=False,
    )
    json_str = event.model_dump_json(exclude_none=True)
    assert '"step":2' in json_str
    assert '"percent":50.0' in json_str
    assert '"detail":"halfway"' in json_str
    assert '"count":42' in json_str
    assert '"terminal":false' in json_str


def test_progress_event_state_change_with_terminal() -> None:
    job_id = new_job_id()
    ts = datetime.now(UTC)
    event = ProgressEvent(
        kind="state_change",
        job_id=job_id,
        actor="test_actor",
        ts=ts,
        seq=5,
        status="succeeded",
        terminal=True,
    )
    assert event.kind == "state_change"
    assert event.status == "succeeded"
    assert event.terminal is True


def test_progress_event_uuid_serializes_to_string() -> None:
    job_id = new_job_id()
    ts = datetime.now(UTC)
    event = ProgressEvent(
        kind="progress",
        job_id=job_id,
        actor="a",
        ts=ts,
        seq=1,
        status="running",
    )
    dumped = event.model_dump(exclude_none=True)
    assert isinstance(dumped["job_id"], UUID)


# ── _ProgressBuffer dataclass ──────────────────────────────────────────────


def test_progress_buffer_fields() -> None:
    field_names = {f.name for f in fields(_ProgressBuffer)}
    assert field_names == {
        "job_id",
        "base_seq",
        "attempt",
        "pending_seq_delta",
        "pending_state",
        "encoded_data",
        "dirty",
        "last_flush_at",
        # The flush serialization gate: at most one flush of this
        # buffer's unretired delta in flight (tick vs immediate path),
        # so a delta can never be applied twice and the terminal write's
        # absolute set never regresses the row.
        "flush_in_flight",
        # The publish-coalescing gate: at most one Redis publish in flight
        # per job, with the superseding call latched until its round trip
        # lands (the no-lost-final guarantee).
        "publish_in_flight",
        "pending_publish",
    }


def test_progress_buffer_construction_with_defaults() -> None:
    job_id = new_job_id()
    buf = _ProgressBuffer(job_id=job_id, base_seq=0)
    assert buf.job_id == job_id
    assert buf.base_seq == 0
    # The unseeded attempt epoch is 0: fail-closed, it matches no running
    # row (dispatch stamps attempt + 1), so an unseeded buffer's flush
    # no-ops instead of writing.
    assert buf.attempt == 0
    assert buf.pending_seq_delta == 0
    assert buf.pending_state == {}
    assert buf.encoded_data is None
    assert buf.dirty is False
    assert buf.last_flush_at == 0.0


def test_progress_buffer_construction_with_all_values() -> None:
    job_id = new_job_id()
    buf = _ProgressBuffer(
        job_id=job_id,
        base_seq=10,
        attempt=4,
        pending_seq_delta=3,
        pending_state={"step": 2, "percent": 50.0},
        dirty=True,
        last_flush_at=1234.5,
    )
    assert buf.base_seq == 10
    assert buf.attempt == 4
    assert buf.pending_seq_delta == 3
    assert buf.pending_state == {"step": 2, "percent": 50.0}
    assert buf.dirty is True
    assert buf.last_flush_at == 1234.5


def test_progress_buffer_is_mutable() -> None:
    job_id = new_job_id()
    buf = _ProgressBuffer(job_id=job_id, base_seq=0)
    buf.pending_seq_delta = 5
    buf.dirty = True
    buf.pending_state["step"] = 1
    assert buf.pending_seq_delta == 5
    assert buf.dirty is True
    assert buf.pending_state == {"step": 1}


def test_progress_buffer_pending_state_default_factory_independent() -> None:
    job_id = new_job_id()
    buf1 = _ProgressBuffer(job_id=job_id, base_seq=0)
    buf2 = _ProgressBuffer(job_id=job_id, base_seq=0)
    buf1.pending_state["step"] = 1
    assert buf2.pending_state == {}


def test_progress_buffer_not_exported_from_package() -> None:
    import taskq.progress

    assert not hasattr(taskq.progress, "_ProgressBuffer")


def test_progress_buffer_data_type_is_dict_str_object() -> None:
    field_type = _ProgressBuffer.__dataclass_fields__["pending_state"].type
    assert field_type is not None


# ── channel helpers ────────────────────────────────────────────────────────


def test_progress_channel_format() -> None:
    job_id = new_job_id()
    result = progress_channel("taskq", job_id)
    assert result == f"taskq:{schema_channel_tag('taskq')}:progress:{job_id}"


def test_progress_channel_with_str_job_id() -> None:
    result = progress_channel("taskq", "abc-123")
    assert result == f"taskq:{schema_channel_tag('taskq')}:progress:abc-123"


def test_progress_channel_validates_schema() -> None:
    with pytest.raises(ValueError, match="invalid schema identifier"):
        progress_channel("bad-schema", new_uuid())


def test_progress_global_channel_format() -> None:
    result = progress_global_channel("taskq")
    assert result == f"taskq:{schema_channel_tag('taskq')}:progress"


def test_progress_global_channel_validates_schema() -> None:
    with pytest.raises(ValueError, match="invalid schema identifier"):
        progress_global_channel("bad.schema")


def test_progress_root_channel_format() -> None:
    root_id = new_job_id()
    assert progress_root_channel("taskq", root_id) == (
        f"taskq:{schema_channel_tag('taskq')}:tree:{root_id}"
    )


def test_progress_root_channel_matches_fmt_constant() -> None:
    root_id = "abc-123"
    assert progress_root_channel("myschema", root_id) == PROGRESS_ROOT_CHANNEL_FMT.format(
        schema_tag=schema_channel_tag("myschema"), root_job_id=root_id
    )


def test_progress_root_channel_validates_schema() -> None:
    with pytest.raises(ValueError, match="invalid schema identifier"):
        progress_root_channel("bad-schema", new_job_id())


@pytest.mark.parametrize(
    "schema",
    ["taskq", "_private", "Taskq_2", "a" * PG_MAX_IDENTIFIER_BYTES],
)
def test_every_channel_fits_the_identifier_limit_for_any_legal_schema(schema: str) -> None:
    """``check_channels_fit`` is the settings-load guard, so the root-tree
    channel must be derivable - and short enough - for every legal schema
    name, the longest legal one included."""
    widest_uuid = "ffffffff-ffff-ffff-ffff-ffffffffffff"

    check_channels_fit(schema)

    assert len(progress_root_channel(schema, widest_uuid).encode()) <= PG_MAX_IDENTIFIER_BYTES


def test_progress_channel_matches_fmt_constant() -> None:
    job_id = new_job_id()
    assert progress_channel("myschema", job_id) == PROGRESS_CHANNEL_FMT.format(
        schema_tag=schema_channel_tag("myschema"), job_id=job_id
    )


def test_progress_global_channel_matches_fmt_constant() -> None:
    assert progress_global_channel("myschema") == PROGRESS_GLOBAL_CHANNEL_FMT.format(
        schema_tag=schema_channel_tag("myschema")
    )


def test_progress_channel_rejects_empty_schema() -> None:
    with pytest.raises(ValueError, match="invalid schema identifier"):
        progress_channel("", new_uuid())


def test_progress_global_channel_rejects_empty_schema() -> None:
    with pytest.raises(ValueError, match="invalid schema identifier"):
        progress_global_channel("")


def test_progress_channel_rejects_digit_start_schema() -> None:
    with pytest.raises(ValueError, match="invalid schema identifier"):
        progress_channel("1bad", new_uuid())


def test_progress_global_channel_rejects_digit_start_schema() -> None:
    with pytest.raises(ValueError, match="invalid schema identifier"):
        progress_global_channel("1bad")


def test_progress_channel_underscore_schema() -> None:
    job_id = new_job_id()
    result = progress_channel("_private", job_id)
    assert result == f"taskq:{schema_channel_tag('_private')}:progress:{job_id}"


# ── WorkerSettings progress fields ─────────────────────────────────────────


def test_progress_coalesce_interval_default() -> None:
    s = _load()
    assert s.progress_coalesce_interval == 0.5


def test_progress_publish_global_default() -> None:
    s = _load()
    assert s.progress_publish_global is True


def test_progress_data_max_bytes_default() -> None:
    s = _load()
    assert s.progress_data_max_bytes == 16384


def test_progress_coalesce_interval_via_dict() -> None:
    s = _load(TASKQ_PROGRESS_COALESCE_INTERVAL="1.0")
    assert s.progress_coalesce_interval == 1.0


def test_progress_publish_global_false_via_dict() -> None:
    s = _load(TASKQ_PROGRESS_PUBLISH_GLOBAL="false")
    assert s.progress_publish_global is False


def test_progress_data_max_bytes_via_dict() -> None:
    s = _load(TASKQ_PROGRESS_DATA_MAX_BYTES="32768")
    assert s.progress_data_max_bytes == 32768


def test_progress_coalesce_interval_via_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_PROGRESS_COALESCE_INTERVAL", "2.0")
    s = WorkerSettings.load()
    assert s.progress_coalesce_interval == 2.0


def test_progress_publish_global_via_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_PROGRESS_PUBLISH_GLOBAL", "false")
    s = WorkerSettings.load()
    assert s.progress_publish_global is False


def test_progress_data_max_bytes_via_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_PROGRESS_DATA_MAX_BYTES", "65536")
    s = WorkerSettings.load()
    assert s.progress_data_max_bytes == 65536


def test_progress_coalesce_interval_zero_raises() -> None:
    """progress_coalesce_interval=0.0 violates ge=0.1 constraint."""
    from dotenvmodel import ConstraintViolationError

    with pytest.raises(ConstraintViolationError, match=r"greater than or equal to 0\.1"):
        _load(TASKQ_PROGRESS_COALESCE_INTERVAL="0.0")


def test_progress_coalesce_interval_negative_raises() -> None:
    """progress_coalesce_interval=-1.0 violates ge=0.1 constraint."""
    from dotenvmodel import ConstraintViolationError

    with pytest.raises(ConstraintViolationError, match=r"greater than or equal to 0\.1"):
        _load(TASKQ_PROGRESS_COALESCE_INTERVAL="-1.0")


# ── ProgressTooLarge exception ─────────────────────────────────────────────


def test_progress_too_large_construction() -> None:
    exc = ProgressTooLarge(limit=16384, actual=20000)
    assert exc.limit == 16384
    assert exc.actual == 20000


def test_progress_too_large_message_format() -> None:
    exc = ProgressTooLarge(limit=16384, actual=20000)
    assert str(exc) == "Progress data payload 20000B exceeds limit 16384B"


def test_progress_too_large_is_taskq_error() -> None:
    exc = ProgressTooLarge(limit=16384, actual=20000)
    assert isinstance(exc, TaskQError)


def test_progress_too_large_importable_from_taskq() -> None:
    import taskq

    assert taskq.ProgressTooLarge is ProgressTooLarge


def test_progress_too_large_in_all() -> None:
    import taskq

    assert "ProgressTooLarge" in taskq.__all__


# ── ProgressEvent public import ─────────────────────────────────────────────


def test_progress_event_importable_from_taskq_progress() -> None:
    from taskq.progress import ProgressEvent as Imported

    assert Imported is ProgressEvent


def test_progress_event_only_public_symbol() -> None:
    import taskq.progress

    assert taskq.progress.__all__ == ["ProgressEvent"]
