"""Unit tests for Streamlit dashboard configuration and cold-start handling."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import httpx
import pytest

from dashboard.app import API_TIMEOUT_SEC, fetch_json_status, resolve_api_base_url


def test_resolve_api_base_url_priority(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("API_BASE_URL", "https://env-api.onrender.com/")
    with patch("dashboard.app.st.secrets", {"API_BASE_URL": "https://secret-api.onrender.com/"}):
        assert resolve_api_base_url() == "https://secret-api.onrender.com"

    with patch("dashboard.app.st.secrets", {}):
        assert resolve_api_base_url() == "https://env-api.onrender.com"

    monkeypatch.delenv("API_BASE_URL", raising=False)
    with patch("dashboard.app.st.secrets", {}):
        assert resolve_api_base_url() == "http://localhost:8000"

    broken_secrets = MagicMock()
    broken_secrets.get.side_effect = FileNotFoundError("no secrets.toml")
    with patch("dashboard.app.st.secrets", broken_secrets):
        assert resolve_api_base_url() == "http://localhost:8000"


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
