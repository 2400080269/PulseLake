"""DuckDB + Delta Lake query repository with safe read-only SQL execution."""

from __future__ import annotations

import logging
import os
import re
import time
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
from deltalake import DeltaTable

from api.config import (
    Settings,
    clean_env_str,
    get_process_rss_mb,
    is_remote_uri,
    join_lakehouse_path,
)
from api.schemas import (
    CategoriesResponse,
    CategoryMetric,
    FailureReasonCount,
    HealthResponse,
    OverviewMetricsResponse,
    QuarantinedRecord,
    QuarantineResponse,
    RevenueTrendPoint,
)

logger = logging.getLogger("pulselake.api.database")

FORBIDDEN_SQL_KEYWORDS: tuple[str, ...] = (
    "INSERT",
    "UPDATE",
    "DELETE",
    "DROP",
    "ALTER",
    "CREATE",
    "ATTACH",
    "DETACH",
    "COPY",
    "EXPORT",
    "IMPORT",
    "INSTALL",
    "LOAD",
    "PRAGMA",
    "CALL",
    "SET",
    "VACUUM",
    "MERGE",
    "TRUNCATE",
    "REPLACE",
    "GRANT",
    "REVOKE",
)

FORBIDDEN_SQL_FUNCTIONS: tuple[str, ...] = (
    "READ_CSV",
    "READ_PARQUET",
    "READ_JSON",
    "READ_TEXT",
    "GLOB",
    "GETENV",
    "DUCKDB_SECRETS",
    "DELTA_SCAN",
)

EMPTY_GOLD_DDL = """
CREATE TABLE gold_metrics (
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    category VARCHAR,
    total_events BIGINT,
    page_views BIGINT,
    add_to_carts BIGINT,
    checkouts BIGINT,
    purchases BIGINT,
    cart_abandonments BIGINT,
    payment_failures BIGINT,
    revenue DOUBLE,
    avg_order_value DOUBLE,
    active_sessions BIGINT,
    conversion_rate DOUBLE,
    cart_abandonment_rate DOUBLE,
    payment_failure_rate DOUBLE,
    payment_failure_spike BOOLEAN,
    updated_at TIMESTAMP
);
"""

EMPTY_QUARANTINE_DDL = """
CREATE TABLE quarantine (
    event_id VARCHAR,
    session_id VARCHAR,
    user_id VARCHAR,
    event_type VARCHAR,
    product_id VARCHAR,
    category VARCHAR,
    price DOUBLE,
    quantity INTEGER,
    country VARCHAR,
    device VARCHAR,
    event_timestamp VARCHAR,
    raw_payload VARCHAR,
    failure_reason VARCHAR,
    ingestion_timestamp TIMESTAMP,
    quarantined_at TIMESTAMP
);
"""


class UnsafeSQLError(ValueError):
    """Raised when generated or requested SQL violates read-only safety constraints."""


def validate_readonly_sql(sql: str) -> str:
    """Validate that `sql` is a single safe read-only SELECT/WITH query."""
    cleaned = sql.strip()
    if cleaned.endswith(";"):
        cleaned = cleaned[:-1].strip()
    if not cleaned:
        raise UnsafeSQLError("SQL query is empty.")
    if ";" in cleaned:
        raise UnsafeSQLError("Multiple SQL statements are not allowed.")

    # Strip SQL comments before checking leading keyword and forbidden tokens.
    no_comments = re.sub(r"--[^\n]*", " ", cleaned)
    no_comments = re.sub(r"/\*.*?\*/", " ", no_comments, flags=re.DOTALL)
    normalized = " ".join(no_comments.split())
    upper_sql = normalized.upper()

    if not (upper_sql.startswith("SELECT ") or upper_sql.startswith("WITH ")):
        raise UnsafeSQLError("Only read-only SELECT or WITH queries are permitted.")

    for keyword in FORBIDDEN_SQL_KEYWORDS:
        if re.search(rf"\b{keyword}\b", upper_sql):
            raise UnsafeSQLError(f"Forbidden SQL keyword detected: {keyword}")

    for fn_name in FORBIDDEN_SQL_FUNCTIONS:
        if re.search(rf"\b{fn_name}\s*\(", upper_sql):
            raise UnsafeSQLError(f"Forbidden SQL function detected: {fn_name}")

    return cleaned


def _serialize_value(value: Any) -> Any:
    """Convert DuckDB result values into JSON-safe Python primitives."""
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return value


class LakehouseRepository:
    """Queries Gold and Quarantine Delta tables via DuckDB and delta-rs."""

    def __init__(
        self,
        delta_base_path: str | Path = "data/delta",
        settings: Settings | None = None,
    ) -> None:
        self.settings = settings
        self.delta_base_path = clean_env_str(delta_base_path)
        self.gold_metrics_path = join_lakehouse_path(self.delta_base_path, "gold", "metrics")
        self.quarantine_path = join_lakehouse_path(self.delta_base_path, "quarantine")
        self.memory_limit = settings.duckdb_memory_limit if settings else "256MB"
        self.threads = settings.duckdb_threads if settings else 2
        self.preserve_insertion_order = (
            settings.duckdb_preserve_insertion_order if settings else False
        )
        self._storage_options = settings.s3_storage_options() if settings else {}

    @staticmethod
    def _delta_table_exists(location: str) -> bool:
        if is_remote_uri(location):
            return True
        return (Path(location) / "_delta_log").is_dir()

    def _register_delta_or_empty(
        self,
        con: duckdb.DuckDBPyConnection,
        table_name: str,
        location: str,
        empty_ddl: str,
    ) -> bool:
        if not self._delta_table_exists(location):
            con.execute(empty_ddl)
            return False

        try:
            storage_opts = (
                (self._storage_options or None) if is_remote_uri(location) else None
            )
            opts_view = storage_opts or {}
            logger.warning(
                "Opening DeltaTable uri=%r keys=%s aws_env_keys=%s endpoint=%r region=%r "
                "virtual_hosted=%r access_key_len=%d secret_key_len=%d",
                location,
                sorted(opts_view.keys()),
                [k for k in sorted(os.environ) if k.startswith("AWS_")],
                opts_view.get("AWS_ENDPOINT_URL"),
                opts_view.get("AWS_REGION"),
                opts_view.get("AWS_VIRTUAL_HOSTED_STYLE_REQUEST"),
                len(opts_view.get("AWS_ACCESS_KEY_ID", "")),
                len(opts_view.get("AWS_SECRET_ACCESS_KEY", "")),
            )
            dt = DeltaTable(location, storage_options=storage_opts)
            arrow_dataset = dt.to_pyarrow_dataset()
            con.register(table_name, arrow_dataset)
            return True
        except (KeyboardInterrupt, SystemExit):
            raise
        except BaseException as exc:
            # Catch both Python errors and PyO3 Rust panics (e.g. InvalidUri) gracefully.
            logger.warning(
                "Could not open Delta table '%s' via delta-rs (%s): %s",
                table_name,
                location,
                exc,
            )
            if not is_remote_uri(location):
                try:
                    con.execute("INSTALL delta; LOAD delta;")
                    posix_path = Path(location).resolve().as_posix().replace("'", "''")
                    con.execute(
                        f"CREATE OR REPLACE VIEW {table_name} "
                        f"AS SELECT * FROM delta_scan('{posix_path}');"
                    )
                    return True
                except Exception as scan_exc:
                    logger.warning(
                        "Fallback delta_scan failed for '%s': %s",
                        table_name,
                        scan_exc,
                    )
            con.execute(empty_ddl)
            return False

    def _configure_duckdb(self, con: duckdb.DuckDBPyConnection) -> None:
        preserve = "true" if self.preserve_insertion_order else "false"
        con.execute(f"SET memory_limit='{self.memory_limit}';")
        con.execute(f"SET threads={int(self.threads)};")
        con.execute(f"SET preserve_insertion_order={preserve};")

    def _connect(self) -> tuple[duckdb.DuckDBPyConnection, dict[str, bool]]:
        con = duckdb.connect(database=":memory:")
        self._configure_duckdb(con)
        gold_ok = self._register_delta_or_empty(
            con,
            "gold_metrics",
            self.gold_metrics_path,
            EMPTY_GOLD_DDL,
        )
        quarantine_ok = self._register_delta_or_empty(
            con,
            "quarantine",
            self.quarantine_path,
            EMPTY_QUARANTINE_DDL,
        )
        return con, {"gold_metrics": gold_ok, "quarantine": quarantine_ok}

    def get_health(self, environment: str | None = None) -> HealthResponse:
        """Return Delta table readiness, row counts, environment, and RSS memory."""
        con, tables = self._connect()
        try:
            gold_rows = con.execute("SELECT COUNT(*) FROM gold_metrics").fetchone()[0]
            quarantine_rows = con.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0]
            env_name = environment or (self.settings.env if self.settings else "development")
            return HealthResponse(
                status="ok",
                tables_available=tables,
                gold_rows=int(gold_rows),
                quarantine_rows=int(quarantine_rows),
                environment=env_name,
                memory_rss_mb=get_process_rss_mb(),
                timestamp=datetime.now(UTC),
            )
        finally:
            con.close()

    def get_overview(self, minutes: int | None = None) -> OverviewMetricsResponse:
        """Aggregate live KPIs across Gold windows and Quarantine counts."""
        con, tables = self._connect()
        try:
            quarantined_count = int(
                con.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0]
            )
            where_clause = ""
            if minutes is not None and minutes > 0:
                where_clause = (
                    "WHERE window_end >= "
                    f"(SELECT MAX(window_end) - INTERVAL '{int(minutes)} minutes' "
                    "FROM gold_metrics)"
                )

            row = con.execute(
                f"""
                SELECT
                    COUNT(*) AS row_count,
                    COUNT(DISTINCT window_start) AS window_count,
                    COALESCE(SUM(revenue), 0.0) AS live_revenue,
                    COALESCE(SUM(purchases), 0) AS purchases,
                    COALESCE(SUM(page_views), 0) AS page_views,
                    COALESCE(SUM(add_to_carts), 0) AS add_to_carts,
                    COALESCE(SUM(checkouts), 0) AS checkouts,
                    COALESCE(SUM(cart_abandonments), 0) AS cart_abandonments,
                    COALESCE(SUM(payment_failures), 0) AS payment_failures,
                    COALESCE(SUM(CASE WHEN payment_failure_spike THEN 1 ELSE 0 END), 0) AS spikes
                FROM gold_metrics
                {where_clause}
                """
            ).fetchone()

            window_sessions = con.execute(
                f"""
                SELECT COALESCE(MAX(window_sessions), 0)
                FROM (
                    SELECT window_start, SUM(active_sessions) AS window_sessions
                    FROM gold_metrics
                    {where_clause}
                    GROUP BY window_start
                ) t
                """
            ).fetchone()[0]

            row_count = int(row[0] or 0)
            window_count = max(int(row[1] or 0), 1)
            live_revenue = round(float(row[2] or 0.0), 2)
            purchases = int(row[3] or 0)
            page_views = int(row[4] or 0)
            add_to_carts = int(row[5] or 0)
            checkouts = int(row[6] or 0)
            cart_abandonments = int(row[7] or 0)
            payment_failures = int(row[8] or 0)
            spikes = int(row[9] or 0)

            orders_per_min = round(purchases / window_count, 2) if row_count > 0 else 0.0
            conversion_rate = (
                round((purchases / page_views) * 100.0, 2) if page_views > 0 else 0.0
            )
            cart_abandonment_rate = (
                round(min((cart_abandonments / add_to_carts) * 100.0, 100.0), 2)
                if add_to_carts > 0
                else 0.0
            )
            payment_total = purchases + payment_failures
            payment_failure_rate = (
                round((payment_failures / payment_total) * 100.0, 2)
                if payment_total > 0
                else 0.0
            )

            return OverviewMetricsResponse(
                live_revenue=live_revenue,
                orders_per_min=orders_per_min,
                total_orders=purchases,
                active_sessions=int(window_sessions or 0),
                conversion_rate=conversion_rate,
                cart_abandonment_rate=cart_abandonment_rate,
                payment_failure_rate=payment_failure_rate,
                payment_failure_spikes=spikes,
                quarantined_records=quarantined_count,
                page_views=page_views,
                add_to_carts=add_to_carts,
                checkouts=checkouts,
                purchases=purchases,
                cart_abandonments=cart_abandonments,
                payment_failures=payment_failures,
                window_minutes=minutes,
                has_data=tables["gold_metrics"] and row_count > 0,
            )
        finally:
            con.close()

    def get_categories(self, minutes: int = 15) -> CategoriesResponse:
        """Return category performance and per-minute revenue trend over `minutes`."""
        con, tables = self._connect()
        lookback = max(int(minutes), 1)
        try:
            filter_sql = (
                "WHERE window_end >= "
                f"(SELECT MAX(window_end) - INTERVAL '{lookback} minutes' FROM gold_metrics)"
            )
            cat_rows = con.execute(
                f"""
                SELECT
                    category,
                    ROUND(COALESCE(SUM(revenue), 0.0), 2) AS revenue,
                    COALESCE(SUM(purchases), 0) AS purchases,
                    COALESCE(SUM(page_views), 0) AS page_views,
                    COALESCE(SUM(add_to_carts), 0) AS add_to_carts,
                    COALESCE(SUM(cart_abandonments), 0) AS cart_abandonments,
                    COALESCE(SUM(payment_failures), 0) AS payment_failures
                FROM gold_metrics
                {filter_sql}
                GROUP BY category
                ORDER BY revenue DESC, purchases DESC
                """
            ).fetchall()

            categories: list[CategoryMetric] = []
            for r in cat_rows:
                rev = float(r[1] or 0.0)
                purchases = int(r[2] or 0)
                views = int(r[3] or 0)
                carts = int(r[4] or 0)
                abandons = int(r[5] or 0)
                failures = int(r[6] or 0)
                categories.append(
                    CategoryMetric(
                        category=str(r[0]),
                        revenue=rev,
                        purchases=purchases,
                        page_views=views,
                        add_to_carts=carts,
                        cart_abandonments=abandons,
                        payment_failures=failures,
                        conversion_rate=round((purchases / views) * 100.0, 2) if views > 0 else 0.0,
                        cart_abandonment_rate=(
                            round(min((abandons / carts) * 100.0, 100.0), 2) if carts > 0 else 0.0
                        ),
                        avg_order_value=round(rev / purchases, 2) if purchases > 0 else 0.0,
                    )
                )

            trend_rows = con.execute(
                f"""
                SELECT
                    window_start,
                    window_end,
                    ROUND(COALESCE(SUM(revenue), 0.0), 2) AS revenue,
                    COALESCE(SUM(purchases), 0) AS purchases,
                    COALESCE(SUM(page_views), 0) AS page_views,
                    COALESCE(SUM(add_to_carts), 0) AS add_to_carts,
                    COALESCE(SUM(cart_abandonments), 0) AS cart_abandonments,
                    COALESCE(SUM(payment_failures), 0) AS payment_failures,
                    BOOL_OR(payment_failure_spike) AS payment_failure_spike
                FROM gold_metrics
                {filter_sql}
                GROUP BY window_start, window_end
                ORDER BY window_start ASC
                """
            ).fetchall()

            revenue_trend: list[RevenueTrendPoint] = []
            for t in trend_rows:
                carts = int(t[5] or 0)
                abandons = int(t[6] or 0)
                revenue_trend.append(
                    RevenueTrendPoint(
                        window_start=t[0],
                        window_end=t[1],
                        revenue=float(t[2] or 0.0),
                        purchases=int(t[3] or 0),
                        page_views=int(t[4] or 0),
                        cart_abandonment_rate=(
                            round(min((abandons / carts) * 100.0, 100.0), 2) if carts > 0 else 0.0
                        ),
                        payment_failures=int(t[7] or 0),
                        payment_failure_spike=bool(t[8]),
                    )
                )

            return CategoriesResponse(
                minutes=lookback,
                categories=categories,
                revenue_trend=revenue_trend,
                has_data=tables["gold_metrics"] and (len(categories) > 0 or len(revenue_trend) > 0),
            )
        finally:
            con.close()

    def get_quarantine(self, limit: int = 50) -> QuarantineResponse:
        """Return quarantine total, failure reason breakdown, and latest sample records."""
        con, tables = self._connect()
        capped_limit = max(1, min(int(limit), 500))
        try:
            total = int(con.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0])
            breakdown_rows = con.execute(
                """
                SELECT COALESCE(failure_reason, 'unknown') AS reason, COUNT(*) AS cnt
                FROM quarantine
                GROUP BY reason
                ORDER BY cnt DESC, reason ASC
                """
            ).fetchall()
            breakdown = [
                FailureReasonCount(failure_reason=str(r[0]), count=int(r[1]))
                for r in breakdown_rows
            ]

            recent_rows = con.execute(
                """
                SELECT
                    event_id,
                    session_id,
                    event_type,
                    category,
                    price,
                    quantity,
                    event_timestamp,
                    COALESCE(failure_reason, 'unknown') AS failure_reason,
                    quarantined_at,
                    raw_payload
                FROM quarantine
                ORDER BY quarantined_at DESC NULLS LAST
                LIMIT ?
                """,
                [capped_limit],
            ).fetchall()

            records = [
                QuarantinedRecord(
                    event_id=r[0],
                    session_id=r[1],
                    event_type=r[2],
                    category=r[3],
                    price=float(r[4]) if r[4] is not None else None,
                    quantity=int(r[5]) if r[5] is not None else None,
                    event_timestamp=r[6],
                    failure_reason=str(r[7]),
                    quarantined_at=r[8],
                    raw_payload=r[9],
                )
                for r in recent_rows
            ]

            return QuarantineResponse(
                total_quarantined=total,
                failure_breakdown=breakdown,
                recent_records=records,
                has_data=tables["quarantine"] and total > 0,
            )
        finally:
            con.close()

    def get_table_schemas(self) -> dict[str, list[dict[str, str]]]:
        """Inspect live DuckDB column schemas for `gold_metrics` and `quarantine`."""
        con, _ = self._connect()
        try:
            schemas: dict[str, list[dict[str, str]]] = {}
            for table_name in ("gold_metrics", "quarantine"):
                desc = con.execute(f"DESCRIBE {table_name}").fetchall()
                schemas[table_name] = [
                    {"column": str(row[0]), "type": str(row[1])} for row in desc
                ]
            return schemas
        finally:
            con.close()

    def execute_readonly_sql(
        self,
        sql: str,
        max_rows: int = 100,
    ) -> tuple[list[str], list[dict[str, Any]], float]:
        """Validate and execute a read-only DuckDB query against Lakehouse tables."""
        safe_sql = validate_readonly_sql(sql)
        con, _ = self._connect()
        start = time.perf_counter()
        try:
            cursor = con.execute(safe_sql)
            columns = [col[0] for col in (cursor.description or [])]
            fetched = cursor.fetchmany(max_rows)
            rows = [
                {col: _serialize_value(val) for col, val in zip(columns, row, strict=True)}
                for row in fetched
            ]
            elapsed_ms = round((time.perf_counter() - start) * 1000.0, 2)
            return columns, rows, elapsed_ms
        finally:
            con.close()
