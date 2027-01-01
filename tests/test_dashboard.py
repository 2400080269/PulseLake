"""Unit tests for Streamlit dashboard configuration, SaaS UI rendering, and cold starts."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock, patch

import httpx
import pytest
from streamlit.testing.v1 import AppTest

from dashboard.app import (
    API_TIMEOUT_SEC,
    DEFAULT_PROD_API_URL,
    fetch_json_status,
    resolve_api_base_url,
)


def test_resolve_api_base_url_priority(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("API_BASE_URL", "https://env-api.onrender.com/")
    with patch("dashboard.app.st.secrets", {"API_BASE_URL": "https://secret-api.onrender.com/"}):
        assert resolve_api_base_url() == "https://secret-api.onrender.com"

    with patch("dashboard.app.st.secrets", {}):
        assert resolve_api_base_url() == "https://env-api.onrender.com"

    monkeypatch.delenv("API_BASE_URL", raising=False)
    with patch("dashboard.app.st.secrets", {}):
        assert resolve_api_base_url() == DEFAULT_PROD_API_URL
        assert resolve_api_base_url() == "https://pulselake-api.onrender.com"

    broken_secrets = MagicMock()
    broken_secrets.get.side_effect = FileNotFoundError("no secrets.toml")
    with patch("dashboard.app.st.secrets", broken_secrets):
        assert resolve_api_base_url() == "https://pulselake-api.onrender.com"


def test_dashboard_cold_start_timeout_and_waking_status() -> None:
    assert API_TIMEOUT_SEC >= 60.0

    with patch("dashboard.app.httpx.Client") as mock_client_cls:
        mock_client = mock_client_cls.return_value.__enter__.return_value
        mock_client.get.side_effect = httpx.ReadTimeout("timed out")
        data, status = fetch_json_status("https://pulselake-api.onrender.com", "/health")
        assert data is None
        assert status == "waking"

        mock_resp = MagicMock()
        mock_resp.status_code = 503
        mock_client.get.side_effect = None
        mock_client.get.return_value = mock_resp
        data, status = fetch_json_status("https://pulselake-api.onrender.com", "/health")
        assert data is None
        assert status == "waking"


def test_dashboard_renders_all_three_tabs_with_mocked_api() -> None:
    payloads = {
        "/health": {
            "status": "ok",
            "tables_available": {"gold_metrics": True, "quarantine": True},
            "gold_rows": 9,
            "quarantine_rows": 15,
            "environment": "production",
            "memory_rss_mb": 196.78,
        },
        "/api/metrics/overview": {
            "live_revenue": 15357.6,
            "orders_per_min": 13.0,
            "total_orders": 52,
            "active_sessions": 214,
            "conversion_rate": 17.69,
            "cart_abandonment_rate": 31.78,
            "payment_failure_rate": 20.0,
            "payment_failure_spikes": 2,
            "quarantined_records": 15,
            "page_views": 294,
            "add_to_carts": 107,
            "checkouts": 76,
            "purchases": 52,
            "cart_abandonments": 34,
            "payment_failures": 13,
            "window_minutes": 15,
            "has_data": True,
        },
        "/api/metrics/categories": {
            "minutes": 15,
            "has_data": True,
            "categories": [
                {
                    "category": "Electronics",
                    "revenue": 9200.0,
                    "purchases": 20,
                    "page_views": 90,
                    "add_to_carts": 40,
                    "cart_abandonments": 10,
                    "payment_failures": 3,
                    "conversion_rate": 22.22,
                    "cart_abandonment_rate": 25.0,
                    "avg_order_value": 460.0,
                }
            ],
            "revenue_trend": [
                {
                    "window_start": "2027-01-01T10:50:00Z",
                    "window_end": "2027-01-01T10:51:00Z",
                    "revenue": 7200.0,
                    "purchases": 24,
                    "page_views": 140,
                    "cart_abandonment_rate": 28.0,
                    "payment_failures": 5,
                    "payment_failure_spike": False,
                },
                {
                    "window_start": "2027-01-01T10:51:00Z",
                    "window_end": "2027-01-01T10:52:00Z",
                    "revenue": 8157.6,
                    "purchases": 28,
                    "page_views": 154,
                    "cart_abandonment_rate": 31.78,
                    "payment_failures": 8,
                    "payment_failure_spike": True,
                },
            ],
        },
        "/api/quality/quarantine": {
            "total_quarantined": 15,
            "has_data": True,
            "failure_breakdown": [{"failure_reason": "non_positive_price", "count": 7}],
            "recent_records": [
                {
                    "event_id": "evt-q1",
                    "event_type": "purchase",
                    "category": "Electronics",
                    "price": -10.0,
                    "quantity": 1,
                    "failure_reason": "non_positive_price",
                    "event_timestamp": "2027-01-01T10:51:00Z",
                    "quarantined_at": "2027-01-01T10:51:05Z",
                }
            ],
        },
    }

    def _fake_get(url: str, params: dict | None = None) -> MagicMock:
        resp = MagicMock()
        resp.status_code = 200
        for key, body in payloads.items():
            if url.endswith(key):
                resp.json.return_value = body
                return resp
        raise AssertionError(f"Unexpected GET {url}")

    with patch("httpx.Client") as mock_client_cls:
        mock_client = mock_client_cls.return_value.__enter__.return_value
        mock_client.get.side_effect = _fake_get

        app_path = Path(__file__).resolve().parent.parent / "dashboard" / "app.py"
        at = AppTest.from_file(str(app_path), default_timeout=20)
        at.run()

        assert not at.exception
        assert len(at.tabs) == 3
        assert len(at.dataframe) >= 1
