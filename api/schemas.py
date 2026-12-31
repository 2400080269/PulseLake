"""Pydantic request and response schemas for PulseLake API endpoints."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class HealthResponse(BaseModel):
    """Service, lakehouse table readiness, and runtime memory payload."""

    status: str
    tables_available: dict[str, bool]
    gold_rows: int
    quarantine_rows: int
    environment: str
    memory_rss_mb: float
    timestamp: datetime


class OverviewMetricsResponse(BaseModel):
    """Top-level real-time e-commerce KPIs and funnel totals."""

    live_revenue: float
    orders_per_min: float
    total_orders: int
    active_sessions: int
    conversion_rate: float
    cart_abandonment_rate: float
    payment_failure_rate: float
    payment_failure_spikes: int
    quarantined_records: int
    page_views: int
    add_to_carts: int
    checkouts: int
    purchases: int
    cart_abandonments: int
    payment_failures: int
    window_minutes: int | None = None
    has_data: bool


class CategoryMetric(BaseModel):
    """Aggregated category performance over the requested lookback window."""

    category: str
    revenue: float
    purchases: int
    page_views: int
    add_to_carts: int
    cart_abandonments: int
    payment_failures: int
    conversion_rate: float
    cart_abandonment_rate: float
    avg_order_value: float


class RevenueTrendPoint(BaseModel):
    """One-minute tumbling window revenue and funnel snapshot."""

    window_start: datetime
    window_end: datetime
    revenue: float
    purchases: int
    page_views: int
    cart_abandonment_rate: float
    payment_failures: int
    payment_failure_spike: bool


class CategoriesResponse(BaseModel):
    """Top categories and time-series revenue trend payload."""

    minutes: int
    categories: list[CategoryMetric]
    revenue_trend: list[RevenueTrendPoint]
    has_data: bool


class FailureReasonCount(BaseModel):
    """Quarantined record count grouped by validation failure reason."""

    failure_reason: str
    count: int


class QuarantinedRecord(BaseModel):
    """Sample bad record quarantined by the Silver Medallion layer."""

    event_id: str | None = None
    session_id: str | None = None
    event_type: str | None = None
    category: str | None = None
    price: float | None = None
    quantity: int | None = None
    event_timestamp: str | None = None
    failure_reason: str
    quarantined_at: datetime | None = None
    raw_payload: str | None = None


class QuarantineResponse(BaseModel):
    """Data quality observability payload from Silver quarantine Delta table."""

    total_quarantined: int
    failure_breakdown: list[FailureReasonCount]
    recent_records: list[QuarantinedRecord]
    has_data: bool


class AIAskRequest(BaseModel):
    """Natural language analytics query for the AI Copilot."""

    question: str = Field(
        ...,
        min_length=3,
        max_length=500,
        description="Natural language business or data quality question.",
    )


class AIAskResponse(BaseModel):
    """AI Analytics Copilot response with generated SQL, rows, and business insight."""

    question: str
    sql: str
    columns: list[str]
    rows: list[dict[str, Any]]
    row_count: int
    insight: str
    provider_used: str
    execution_ms: float
