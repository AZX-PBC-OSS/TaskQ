from __future__ import annotations

from taskq._ids import new_uuid
from taskq.worker import cron_loop


def test_cron_failure_record_masks_credentials_before_storage() -> None:
    secret = "canary-secret"
    row = {"id": new_uuid()}

    failure = cron_loop._compute_fire_failure(  # pyright: ignore[reportPrivateUsage]
        row, RuntimeError(f"connection failed at pg://operator:{secret}@db.internal")
    )

    assert secret not in failure.error_text
    assert "operator:***" in failure.error_text
