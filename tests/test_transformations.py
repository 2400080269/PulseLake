"""Unit tests for Phase 3 PySpark Medallion transformations."""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    """Create a local SparkSession for Medallion transformation tests."""
    pytest.importorskip("pyspark")
    from spark_jobs.spark_session import build_spark_session

    session = build_spark_session(
        app_name="PulseLake-Tests",
        master="local[2]",
        include_kafka=False,
        include_delta=False,
    )
    yield session
    session.stop()


def _raw_event(**overrides: object) -> str:
    payload: dict[str, object] = {
        "event_id": "evt-001",
        "session_id": "sess_001",
        "user_id": "usr_001",
        "event_type": "purchase",
        "product_id": "PROD-1001",
        "category": "Electronics",
        "price": 100.0,
        "quantity": 2,
        "country": "US",
        "device": "desktop",
        "event_timestamp": "2026-12-28T10:00:10.000000Z",
    }
    payload.update(overrides)
    return json.dumps(payload)


def test_bronze_ingest_transform_attaches_metadata(spark: SparkSession) -> None:
    from spark_jobs.bronze_ingest import build_bronze_dataframe

    raw_df = spark.createDataFrame(
        [(_raw_event(),), ("   ",)],
        ["value"],
    )
    bronze_df = build_bronze_dataframe(raw_df, source_mode="local")
    rows = bronze_df.collect()

    assert len(rows) == 1
    assert rows[0]["topic"] == "local_file"
    assert rows[0]["source"] == "local"
    assert rows[0]["ingestion_timestamp"] is not None
    assert "evt-001" in rows[0]["raw_payload"]


def test_silver_routes_invalid_records_to_quarantine_and_deduplicates(
    spark: SparkSession,
) -> None:
    from pyspark.sql.types import StringType, StructField, StructType, TimestampType

    from spark_jobs.silver_transform import split_silver_and_quarantine

    schema = StructType(
        [
            StructField("raw_payload", StringType(), True),
            StructField("ingestion_timestamp", TimestampType(), True),
        ]
    )
    now = datetime(2026, 12, 28, 10, 5, 0, tzinfo=UTC)
    rows = [
        # Valid unique record
        (_raw_event(event_id="evt-valid-1"), now),
        # Duplicate of evt-valid-1
        (_raw_event(event_id="evt-valid-1"), now),
        # Negative price
        (_raw_event(event_id="evt-neg-price", price=-25.0), now),
        # Null price
        (_raw_event(event_id="evt-null-price", price=None), now),
        # Invalid event type
        (_raw_event(event_id="evt-bad-type", event_type="unknown_action"), now),
        # Missing session_id + invalid quantity
        (_raw_event(event_id="evt-bad-id", session_id="", quantity=0), now),
        # Malformed JSON
        ("{not-valid-json", now),
    ]
    bronze_df = spark.createDataFrame(rows, schema=schema)

    silver_df, quarantine_df = split_silver_and_quarantine(
        bronze_df,
        watermark_delay="5 minutes",
        deduplicate=True,
    )

    silver_rows = silver_df.collect()
    quarantine_rows = quarantine_df.collect()

    assert len(silver_rows) == 1
    assert silver_rows[0]["event_id"] == "evt-valid-1"
    assert silver_rows[0]["event_ts"] is not None

    assert len(quarantine_rows) == 5
    reasons_by_id = {row["event_id"]: row["failure_reason"] for row in quarantine_rows}
    assert "non_positive_price" in reasons_by_id["evt-neg-price"]
    assert "null_price" in reasons_by_id["evt-null-price"]
    assert "invalid_event_type" in reasons_by_id["evt-bad-type"]
    assert "missing_session_id" in reasons_by_id["evt-bad-id"]
    assert "invalid_quantity" in reasons_by_id["evt-bad-id"]
    assert any("malformed_json" in row["failure_reason"] for row in quarantine_rows)


def test_gold_computes_windowed_metrics_and_payment_spikes(spark: SparkSession) -> None:
    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType, StringType, StructField, StructType

    from spark_jobs.gold_aggregations import compute_gold_metrics

    schema = StructType(
        [
            StructField("event_id", StringType(), False),
            StructField("session_id", StringType(), False),
            StructField("user_id", StringType(), False),
            StructField("event_type", StringType(), False),
            StructField("product_id", StringType(), False),
            StructField("category", StringType(), False),
            StructField("price", StringType(), True),
            StructField("quantity", LongType(), False),
            StructField("event_timestamp", StringType(), False),
        ]
    )
    events = [
        ("e1", "s1", "u1", "page_view", "P1", "Electronics", "100.0", 1, "2026-12-28T10:00:05Z"),
        ("e2", "s2", "u2", "page_view", "P1", "Electronics", "100.0", 1, "2026-12-28T10:00:10Z"),
        ("e3", "s1", "u1", "add_to_cart", "P1", "Electronics", "100.0", 2, "2026-12-28T10:00:15Z"),
        ("e4", "s2", "u2", "add_to_cart", "P1", "Electronics", "100.0", 1, "2026-12-28T10:00:20Z"),
        ("e5", "s1", "u1", "checkout", "P1", "Electronics", "100.0", 2, "2026-12-28T10:00:25Z"),
        ("e6", "s1", "u1", "purchase", "P1", "Electronics", "100.0", 2, "2026-12-28T10:00:30Z"),
        (
            "e7",
            "s2",
            "u2",
            "cart_abandonment",
            "P1",
            "Electronics",
            "100.0",
            1,
            "2026-12-28T10:00:35Z",
        ),
        (
            "e8",
            "s3",
            "u3",
            "payment_failed",
            "P1",
            "Electronics",
            "100.0",
            1,
            "2026-12-28T10:00:40Z",
        ),
        (
            "e9",
            "s4",
            "u4",
            "payment_failed",
            "P1",
            "Electronics",
            "100.0",
            1,
            "2026-12-28T10:00:45Z",
        ),
    ]
    silver_df = (
        spark.createDataFrame(events, schema=schema)
        .withColumn("price", F.col("price").cast("double"))
        .withColumn("event_ts", F.to_timestamp(F.col("event_timestamp")))
    )

    gold_df = compute_gold_metrics(silver_df, window_duration="1 minute", use_watermark=False)
    rows = gold_df.collect()

    assert len(rows) == 1
    row = rows[0]
    assert row["category"] == "Electronics"
    assert row["total_events"] == 9
    assert row["page_views"] == 2
    assert row["add_to_carts"] == 2
    assert row["checkouts"] == 1
    assert row["purchases"] == 1
    assert row["cart_abandonments"] == 1
    assert row["payment_failures"] == 2
    assert row["revenue"] == pytest.approx(200.0)
    assert row["avg_order_value"] == pytest.approx(200.0)
    assert row["conversion_rate"] == pytest.approx(50.0)
    assert row["cart_abandonment_rate"] == pytest.approx(50.0)
    assert row["payment_failure_rate"] == pytest.approx(66.67, abs=0.1)
    assert row["payment_failure_spike"] is True
    assert row["active_sessions"] >= 1
