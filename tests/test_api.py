"""Comprehensive pytest suite for Phase 4 FastAPI + DuckDB + AI Copilot."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest
from deltalake import write_deltalake
from fastapi.testclient import TestClient

from api.config import Settings, join_lakehouse_path
from api.database import LakehouseRepository, UnsafeSQLError, validate_readonly_sql
from api.main import create_app


def _seed_delta_tables(delta_base: Path) -> None:
    now = datetime(2026, 12, 28, 12, 10, 0, tzinfo=UTC)
    prev = now - timedelta(minutes=1)

    gold_table = pa.table(
        {
            "window_start": pa.array(
                [prev - timedelta(minutes=1), prev, now - timedelta(minutes=1), now],
                type=pa.timestamp("us", tz="UTC"),
            ),
            "window_end": pa.array(
                [prev, now, now, now + timedelta(minutes=1)],
                type=pa.timestamp("us", tz="UTC"),
            ),
            "category": ["Electronics", "Electronics", "Fashion", "Fashion"],
            "total_events": pa.array([25, 30, 20, 15], type=pa.int64()),
            "page_views": pa.array([10, 12, 10, 8], type=pa.int64()),
            "add_to_carts": pa.array([6, 8, 5, 4], type=pa.int64()),
            "checkouts": pa.array([5, 5, 3, 2], type=pa.int64()),
            "purchases": pa.array([4, 3, 2, 1], type=pa.int64()),
            "cart_abandonments": pa.array([1, 3, 2, 2], type=pa.int64()),
            "payment_failures": pa.array([0, 2, 1, 0], type=pa.int64()),
            "revenue": pa.array([1200.0, 900.0, 180.0, 90.0], type=pa.float64()),
            "avg_order_value": pa.array([300.0, 300.0, 90.0, 90.0], type=pa.float64()),
            "active_sessions": pa.array([6, 7, 5, 4], type=pa.int64()),
            "conversion_rate": pa.array([40.0, 25.0, 20.0, 12.5], type=pa.float64()),
            "cart_abandonment_rate": pa.array([16.67, 37.5, 40.0, 50.0], type=pa.float64()),
            "payment_failure_rate": pa.array([0.0, 40.0, 33.33, 0.0], type=pa.float64()),
            "payment_failure_spike": pa.array([False, True, False, False], type=pa.bool_()),
            "updated_at": pa.array([now, now, now, now], type=pa.timestamp("us", tz="UTC")),
        }
    )
    write_deltalake(str(delta_base / "gold" / "metrics"), gold_table, mode="overwrite")

    quarantine_table = pa.table(
        {
            "event_id": ["evt-q1", "evt-q2", "evt-q3"],
            "session_id": ["sess_1", "sess_2", "sess_3"],
            "user_id": ["usr_1", "usr_2", "usr_3"],
            "event_type": ["purchase", "unknown_action", "add_to_cart"],
            "product_id": ["PROD-1001", "PROD-2001", "PROD-3001"],
            "category": ["Electronics", "Fashion", "Home & Kitchen"],
            "price": pa.array([-19.99, 49.99, None], type=pa.float64()),
            "quantity": pa.array([1, 1, 2], type=pa.int32()),
            "country": ["US", "IN", "GB"],
            "device": ["mobile", "desktop", "mobile"],
            "event_timestamp": [now.isoformat(), now.isoformat(), now.isoformat()],
            "raw_payload": ["{}", "{}", "{}"],
            "failure_reason": ["non_positive_price", "invalid_event_type", "null_price"],
            "ingestion_timestamp": pa.array([now, now, now], type=pa.timestamp("us", tz="UTC")),
            "quarantined_at": pa.array([now, now, now], type=pa.timestamp("us", tz="UTC")),
        }
    )
    write_deltalake(str(delta_base / "quarantine"), quarantine_table, mode="overwrite")


def test_endpoints_handle_missing_tables_gracefully(tmp_path: Path) -> None:
    app = create_app(Settings(_env_file=None, delta_base_path=tmp_path))
    client = TestClient(app)

    root = client.get("/", follow_redirects=False)
    assert root.status_code == 307
    assert root.headers["location"] == "/docs"

    health = client.get("/health")
    assert health.status_code == 200
    h_json = health.json()
    assert h_json["status"] == "ok"
    assert h_json["tables_available"] == {"gold_metrics": False, "quarantine": False}
    assert h_json["gold_rows"] == 0
    assert h_json["environment"] == "development"
    assert h_json["memory_rss_mb"] > 0

    overview = client.get("/api/metrics/overview")
    assert overview.status_code == 200
    assert overview.json()["has_data"] is False
    assert overview.json()["live_revenue"] == 0.0

    categories = client.get("/api/metrics/categories?minutes=15")
    assert categories.status_code == 200
    assert categories.json()["categories"] == []

    quarantine = client.get("/api/quality/quarantine?limit=10")
    assert quarantine.status_code == 200
    assert quarantine.json()["total_quarantined"] == 0


def test_metrics_and_quarantine_endpoints_with_delta_data(tmp_path: Path) -> None:
    _seed_delta_tables(tmp_path)
    app = create_app(Settings(_env_file=None, delta_base_path=tmp_path))
    client = TestClient(app)

    health = client.get("/health").json()
    assert health["tables_available"] == {"gold_metrics": True, "quarantine": True}
    assert health["gold_rows"] == 4
    assert health["quarantine_rows"] == 3

    overview = client.get("/api/metrics/overview").json()
    assert overview["has_data"] is True
    assert overview["live_revenue"] == pytest.approx(2370.0)
    assert overview["total_orders"] == 10
    assert overview["quarantined_records"] == 3
    assert overview["payment_failure_spikes"] == 1
    assert overview["conversion_rate"] == pytest.approx(25.0)

    categories = client.get("/api/metrics/categories?minutes=15").json()
    assert categories["has_data"] is True
    assert categories["categories"][0]["category"] == "Electronics"
    assert categories["categories"][0]["revenue"] == pytest.approx(2100.0)
    assert len(categories["revenue_trend"]) == 3

    quarantine = client.get("/api/quality/quarantine?limit=2").json()
    assert quarantine["total_quarantined"] == 3
    assert len(quarantine["recent_records"]) == 2
    assert len(quarantine["failure_breakdown"]) == 3


def test_ai_copilot_rule_based_fallback(tmp_path: Path) -> None:
    _seed_delta_tables(tmp_path)
    app = create_app(
        Settings(_env_file=None, delta_base_path=tmp_path, ai_provider="fallback")
    )
    client = TestClient(app)

    for question in (
        "Why did cart abandonment spike?",
        "Top performing category right now?",
        "What bad records are in quarantine?",
        "Why did revenue drop in the last 5 minutes?",
    ):
        resp = client.post("/api/ai/ask", json={"question": question})
        assert resp.status_code == 200
        body = resp.json()
        assert body["provider_used"] == "rule_based_fallback"
        assert body["row_count"] >= 1
        assert "SELECT" in body["sql"].upper()
        assert len(body["insight"]) > 15


def test_ai_copilot_openrouter_path_mocked(tmp_path: Path) -> None:
    _seed_delta_tables(tmp_path)
    settings = Settings(
        _env_file=None,
        delta_base_path=tmp_path,
        ai_provider="openrouter",
        openrouter_api_key="test-key",
    )
    app = create_app(settings)
    client = TestClient(app)

    sql_reply = MagicMock()
    sql_reply.json.return_value = {
        "choices": [
            {
                "message": {
                    "content": json.dumps(
                        {
                            "sql": (
                                "SELECT category, SUM(revenue) AS rev "
                                "FROM gold_metrics GROUP BY category ORDER BY rev DESC"
                            )
                        }
                    )
                }
            }
        ]
    }
    sql_reply.raise_for_status.return_value = None

    insight_reply = MagicMock()
    insight_reply.json.return_value = {
        "choices": [
            {"message": {"content": "Electronics leads with $2,100.00 in total revenue."}}
        ]
    }
    insight_reply.raise_for_status.return_value = None

    with patch("api.copilot.httpx.Client") as mock_http_cls:
        mock_client = mock_http_cls.return_value.__enter__.return_value
        mock_client.post.side_effect = [sql_reply, insight_reply]

        resp = client.post("/api/ai/ask", json={"question": "Which category earns the most?"})
        assert resp.status_code == 200
        data = resp.json()
        assert data["provider_used"] == "openrouter"
        assert data["rows"][0]["category"] == "Electronics"
        assert "Electronics" in data["insight"]


def test_sql_safety_validator_blocks_unsafe_queries() -> None:
    assert validate_readonly_sql("SELECT * FROM gold_metrics LIMIT 5;") == (
        "SELECT * FROM gold_metrics LIMIT 5"
    )
    assert validate_readonly_sql("WITH cte AS (SELECT 1 AS x) SELECT * FROM cte").startswith(
        "WITH"
    )

    unsafe_queries = [
        "DROP TABLE gold_metrics",
        "DELETE FROM quarantine",
        "SELECT * FROM gold_metrics; DROP TABLE quarantine",
        "COPY gold_metrics TO 'out.parquet'",
        "SELECT * FROM read_csv('secret.csv')",
        "INSTALL httpfs",
    ]
    for bad_sql in unsafe_queries:
        with pytest.raises(UnsafeSQLError):
            validate_readonly_sql(bad_sql)


def test_duckdb_resource_limits_enforced(tmp_path: Path) -> None:
    settings = Settings(
        _env_file=None,
        delta_base_path=tmp_path,
        duckdb_memory_limit="256MB",
        duckdb_threads=2,
        duckdb_preserve_insertion_order=False,
    )
    repo = LakehouseRepository(delta_base_path=settings.delta_base_path, settings=settings)
    con, _ = repo._connect()
    try:
        threads = con.execute("SELECT current_setting('threads')").fetchone()[0]
        preserve = con.execute("SELECT current_setting('preserve_insertion_order')").fetchone()[0]
        mem_limit = con.execute("SELECT current_setting('memory_limit')").fetchone()[0]
        assert int(threads) == 2
        assert bool(preserve) is False
        assert "MiB" in str(mem_limit) or "MB" in str(mem_limit)
    finally:
        con.close()


def test_s3_uri_and_unreachable_delta_degrade_gracefully(tmp_path: Path) -> None:
    local_settings = Settings(
        _env_file=None,
        delta_base_path=tmp_path,
        aws_access_key_id="ignored-for-local",
    )
    assert local_settings.s3_storage_options() == {}

    settings = Settings(
        _env_file=None,
        env="production",
        delta_base_path=' "s3://pulselake-bucket/delta/" ',
        aws_access_key_id='  "demo-key"  ',
        aws_secret_access_key="  'demo-secret' ",
        aws_endpoint_url='  "https://demo.supabase.co/storage/v1/s3/"  ',
        aws_region="   ",
    )
    assert join_lakehouse_path(settings.delta_base_path, "gold", "metrics") == (
        "s3://pulselake-bucket/delta/gold/metrics"
    )
    opts = settings.s3_storage_options()
    assert opts == {
        "AWS_ACCESS_KEY_ID": "demo-key",
        "AWS_SECRET_ACCESS_KEY": "demo-secret",
        "AWS_ENDPOINT_URL": "https://demo.supabase.co/storage/v1/s3",
        "AWS_REGION": "eu-west-2",
        "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
        "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }

    with patch("api.database.DeltaTable", side_effect=BaseException("InvalidUri panic")) as dt_mock:
        app = create_app(settings)
        client = TestClient(app)

        health = client.get("/health")
        assert health.status_code == 200
        assert health.json()["tables_available"] == {"gold_metrics": False, "quarantine": False}
        assert health.json()["environment"] == "production"
        dt_mock.assert_any_call(
            "s3://pulselake-bucket/delta/gold/metrics",
            storage_options=opts,
        )

        assert client.get("/api/metrics/overview").status_code == 200
        assert client.get("/api/metrics/categories").status_code == 200
        assert client.get("/api/quality/quarantine").status_code == 200
        assert client.post("/api/ai/ask", json={"question": "Top categories?"}).status_code == 200


def test_strict_cors_production_vs_development(tmp_path: Path) -> None:
    prod_default = Settings(_env_file=None, env="production", delta_base_path=tmp_path)
    assert prod_default.cors_origin_list() == []

    prod_explicit = Settings(
        _env_file=None,
        env="production",
        allowed_origins="https://pulselake.streamlit.app, https://admin.pulselake.io",
        delta_base_path=tmp_path,
    )
    assert prod_explicit.cors_origin_list() == [
        "https://pulselake.streamlit.app",
        "https://admin.pulselake.io",
    ]
    app = create_app(prod_explicit)
    client = TestClient(app)

    allowed = client.options(
        "/health",
        headers={
            "Origin": "https://pulselake.streamlit.app",
            "Access-Control-Request-Method": "GET",
        },
    )
    assert allowed.headers.get("access-control-allow-origin") == "https://pulselake.streamlit.app"

    blocked_origin = client.options(
        "/health",
        headers={
            "Origin": "https://evil.example.com",
            "Access-Control-Request-Method": "GET",
        },
    )
    assert "access-control-allow-origin" not in blocked_origin.headers

    blocked_method = client.options(
        "/health",
        headers={
            "Origin": "https://pulselake.streamlit.app",
            "Access-Control-Request-Method": "DELETE",
        },
    )
    assert blocked_method.status_code == 400

    dev_default = Settings(_env_file=None, env="development", delta_base_path=tmp_path)
    assert dev_default.cors_origin_list() == ["*"]


def test_poison_pill_dlq_isolation_and_schema_drift(tmp_path: Path) -> None:
    _seed_delta_tables(tmp_path)
    now = datetime(2026, 12, 28, 12, 15, 0, tzinfo=UTC)

    poison_records = pa.table(
        {
            "event_id": pa.array(
                [None, "evt-neg-amt", "evt-bad-ts", "evt-drift"],
                type=pa.string(),
            ),
            "session_id": pa.array(["s-null", "s-neg", "s-ts", "s-drift"], type=pa.string()),
            "user_id": pa.array(["u1", "u2", "u3", "u4"], type=pa.string()),
            "event_type": pa.array(
                ["purchase", "purchase", "checkout", "purchase"],
                type=pa.string(),
            ),
            "product_id": pa.array(["PROD-1", "PROD-2", "PROD-3", "PROD-4"], type=pa.string()),
            "category": pa.array(["Electronics", "Fashion", "Books", "Sports"], type=pa.string()),
            "price": pa.array([49.99, -99.5, 19.99, 75.0], type=pa.float64()),
            "quantity": pa.array([1, 1, 1, 1], type=pa.int32()),
            "country": pa.array(["US", "US", "GB", "IN"], type=pa.string()),
            "device": pa.array(["mobile", "desktop", "mobile", "tablet"], type=pa.string()),
            "event_timestamp": pa.array(
                [now.isoformat(), now.isoformat(), "not-a-timestamp", now.isoformat()],
                type=pa.string(),
            ),
            "raw_payload": pa.array(
                [
                    '{"event_id":null}',
                    '{"price":-99.5}',
                    '{"event_timestamp":"not-a-timestamp"}',
                    '{"event_id":"evt-drift","extra_col":"unexpected_schema_drift"}',
                ],
                type=pa.string(),
            ),
            "failure_reason": pa.array(
                [
                    "missing_event_id",
                    "non_positive_price",
                    "invalid_event_timestamp",
                    "schema_drift",
                ],
                type=pa.string(),
            ),
            "ingestion_timestamp": pa.array(
                [now, now, now, now],
                type=pa.timestamp("us", tz="UTC"),
            ),
            "quarantined_at": pa.array([now, now, now, now], type=pa.timestamp("us", tz="UTC")),
        }
    )
    write_deltalake(str(tmp_path / "quarantine"), poison_records, mode="append")

    app = create_app(Settings(_env_file=None, delta_base_path=tmp_path))
    client = TestClient(app)

    overview = client.get("/api/metrics/overview")
    assert overview.status_code == 200
    assert overview.json()["live_revenue"] == pytest.approx(2370.0)
    assert overview.json()["quarantined_records"] == 7

    quarantine = client.get("/api/quality/quarantine?limit=10")
    assert quarantine.status_code == 200
    q_json = quarantine.json()
    assert q_json["total_quarantined"] == 7
    reasons = {item["failure_reason"] for item in q_json["failure_breakdown"]}
    assert {
        "missing_event_id",
        "non_positive_price",
        "invalid_event_timestamp",
        "schema_drift",
    }.issubset(reasons)
    assert any(
        "unexpected_schema_drift" in (r["raw_payload"] or "")
        for r in q_json["recent_records"]
    )
