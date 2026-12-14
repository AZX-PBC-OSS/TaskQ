"""Queue-partition bucket identity: the name a partition's budget lives under.

One namespace, one digest, one normalization. Every consumer (the registry's
materialization, the slot-sync authority lookup, the denial telemetry, the
fleet's index predicate) derives the bucket from the same helpers, so this
module pins the identity itself rather than any one caller:

* the name is ``taskq:global:partition:<queue>:<sha256(key)>``, which keeps the
  raw fairness key out of every bucket name, log line, and metric label;
* a missing fairness key folds onto ``'__null__'``, byte-identically to the
  dispatch SQL's ``COALESCE(fairness_key, '__null__')`` bucketing;
* the digest is over UTF-8 bytes, so a long or non-ASCII key produces the same
  bounded-length name;
* the inverse resolves only partition buckets, and the operator-facing digest
  is truncated.
"""

from __future__ import annotations

import hashlib

import pytest

from taskq.constants import (
    QUEUE_PARTITION_CONCURRENCY_PREFIX,
    QUEUE_PARTITION_DIGEST_LOG_CHARS,
    normalize_fairness_key,
    queue_partition_bucket_name,
    queue_partition_digest,
    queue_partition_queue_of,
)
from taskq.ratelimit.registry import queue_concurrency_reservation_name

_SHA256_HEX_LEN = len(hashlib.sha256(b"").hexdigest())

# ── the name ──────────────────────────────────────────────────────────


def test_bucket_name_is_the_namespace_queue_and_key_digest() -> None:
    """The name is exactly prefix + queue + ':' + sha256(key), so the fourth
    ``:``-separated segment is the queue and the fifth is the digest."""
    name = queue_partition_bucket_name("bookings", "tenant-a")

    digest = hashlib.sha256(b"tenant-a").hexdigest()
    assert name == f"{QUEUE_PARTITION_CONCURRENCY_PREFIX}bookings:{digest}"
    assert name.split(":")[3] == "bookings"
    assert len(digest) == _SHA256_HEX_LEN


def test_bucket_name_never_carries_the_raw_key() -> None:
    """A key that looks like a tenant identifier must not appear in the name:
    bucket names land in logs, admin pages, and metric-adjacent surfaces."""
    secret_shaped_key = "customer-42-internal-tenant"

    name = queue_partition_bucket_name("bookings", secret_shaped_key)

    assert secret_shaped_key not in name
    assert hashlib.sha256(secret_shaped_key.encode()).hexdigest() in name


def test_missing_fairness_key_normalizes_to_the_null_partition() -> None:
    """Absent and the literal ``'__null__'`` are one partition, matching the
    claim SQL's ``COALESCE(fairness_key, '__null__')``."""
    assert normalize_fairness_key(None) == "__null__"
    assert normalize_fairness_key("__null__") == "__null__"
    assert queue_partition_bucket_name(
        "bookings", normalize_fairness_key(None)
    ) == queue_partition_bucket_name("bookings", normalize_fairness_key("__null__"))


@pytest.mark.parametrize(
    ("left", "right"),
    [
        pytest.param("tenant-a", "tenant-A", id="case-sensitive"),
        pytest.param("tenant-a", "tenant-a ", id="trailing-space"),
        pytest.param("tenant-a", "ténant-a", id="non-ascii"),
    ],
)
def test_distinct_keys_get_distinct_buckets(left: str, right: str) -> None:
    """Every distinct key string is its own partition: no case folding, no
    trimming, no unicode normalization."""
    assert queue_partition_bucket_name("bookings", left) != queue_partition_bucket_name(
        "bookings", right
    )


def test_long_and_unicode_keys_produce_bounded_names() -> None:
    """A 4 KB key and a non-ASCII key both produce the same-length name, which
    is what keeps a bucket name inside the schema's identifier budget and the
    log line bounded."""
    long_name = queue_partition_bucket_name("bookings", "k" * 4096)
    unicode_name = queue_partition_bucket_name("bookings", "テナント-Ω")

    fixed_length = len(QUEUE_PARTITION_CONCURRENCY_PREFIX) + len("bookings") + 1
    assert len(long_name) == fixed_length + _SHA256_HEX_LEN
    assert len(unicode_name) == fixed_length + _SHA256_HEX_LEN
    assert unicode_name.endswith(hashlib.sha256("テナント-Ω".encode()).hexdigest())


def test_the_same_key_on_two_queues_is_two_buckets() -> None:
    """Partition identity is the pair: one tenant's budget on one queue must
    not be spent by the same tenant on another."""
    assert queue_partition_bucket_name("bookings", "tenant-a") != queue_partition_bucket_name(
        "payments", "tenant-a"
    )


# ── the inverse and the log digest ────────────────────────────────────


def test_queue_of_recovers_the_queue_from_a_partition_bucket() -> None:
    assert queue_partition_queue_of(queue_partition_bucket_name("bookings", "t")) == "bookings"


@pytest.mark.parametrize(
    "bucket_name",
    [
        pytest.param(queue_concurrency_reservation_name("bookings"), id="queue-cap"),
        pytest.param("tenants:tenant-a", id="keyed-reservation"),
        pytest.param("geocode-global", id="static-reservation"),
        pytest.param(QUEUE_PARTITION_CONCURRENCY_PREFIX, id="bare-prefix"),
    ],
)
def test_queue_of_ignores_every_other_bucket_kind(bucket_name: str) -> None:
    """Only partition buckets answer, which is what lets the admission path
    branch on the bucket kind with no second table of names."""
    assert queue_partition_queue_of(bucket_name) is None


def test_log_digest_is_a_truncated_prefix_of_the_bucket_digest() -> None:
    name = queue_partition_bucket_name("bookings", "tenant-a")

    digest = queue_partition_digest(name)

    assert digest is not None
    assert len(digest) == QUEUE_PARTITION_DIGEST_LOG_CHARS
    assert name.rsplit(":", 1)[-1].startswith(digest)
    assert queue_partition_digest(queue_concurrency_reservation_name("bookings")) is None
