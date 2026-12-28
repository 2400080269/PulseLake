"""Benchmarking suite for PulseLake throughput, pipeline latency, and DuckDB APIs."""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import tempfile
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
from deltalake import write_deltalake
from fastapi.testclient import TestClient

REPO_ROOT = Path(__file__).resolve().parent.parent


def percentile(values: list[float], pct: float) -> float:
    """Compute linear-interpolated percentile (e.g., 50 or 95) in milliseconds."""
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = (len(ordered) - 1) * (pct / 100.0)
    low = int(idx)
    high = min(low + 1, len(ordered) - 1)
    frac = idx - low
    return round(ordered[low] + (ordered[high] - ordered[low]) * frac, 2)


def benchmark_producer(num_events: int) -> dict[str, Any]:
    """Measure pure event generation and local JSONL sink throughput."""
    from producer.event_generator import EcommerceEventGenerator, LocalJsonlSink, run_producer

    gen_mem = EcommerceEventGenerator(anomaly_rate=0.05, seed=42)
    t0 = time.perf_counter()
    for _ in range(num_events):
        gen_mem.next_event()
    mem_elapsed = max(time.perf_counter() - t0, 1e-6)

    with tempfile.TemporaryDirectory() as tmp_dir:
        out_path = Path(tmp_dir) / "bench_events.jsonl"
        gen_disk = EcommerceEventGenerator(anomaly_rate=0.05, seed=42)
        sink = LocalJsonlSink(out_path)
        t1 = time.perf_counter()
        stats = run_producer(sink=sink, generator=gen_disk, rate=0, max_events=num_events)
        disk_elapsed = max(time.perf_counter() - t1, 1e-6)

    return {
        "events": num_events,
        "in_memory_events_per_sec": round(num_events / mem_elapsed, 1),
        "jsonl_sink_events_per_sec": round(stats.total_emitted / disk_elapsed, 1),
        "anomalies_injected": stats.anomalies_injected,
    }


def benchmark_medallion_pipeline(num_events: int) -> dict[str, Any]:
    """Measure Bronze -> Silver/Quarantine -> Gold PySpark pipeline latency."""
    try:
        from pyspark.sql import functions as F

        from producer.event_generator import EcommerceEventGenerator, LocalJsonlSink, run_producer
        from spark_jobs.bronze_ingest import build_bronze_dataframe
        from spark_jobs.gold_aggregations import compute_gold_metrics
        from spark_jobs.silver_transform import split_silver_and_quarantine
        from spark_jobs.spark_session import build_spark_session
    except Exception as exc:
        return {"skipped": True, "reason": f"PySpark unavailable: {exc}"}

    spark = None
    try:
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            jsonl_path = tmp_path / "events.jsonl"
            gen = EcommerceEventGenerator(anomaly_rate=0.05, seed=42)
            run_producer(
                sink=LocalJsonlSink(jsonl_path),
                generator=gen,
                rate=0,
                max_events=num_events,
            )

            spark = build_spark_session(
                app_name="PulseLake-Benchmark",
                master="local[2]",
                include_kafka=False,
            )

            t0 = time.perf_counter()
            raw_df = spark.read.text(str(jsonl_path))
            bronze_df = build_bronze_dataframe(raw_df, source_mode="local")
            silver_df, quarantine_df = split_silver_and_quarantine(
                bronze_df,
                watermark_delay="5 minutes",
                deduplicate=True,
            )
            gold_df = compute_gold_metrics(
                silver_df,
                window_duration="1 minute",
                use_watermark=False,
            )

            bronze_cnt = bronze_df.count()
            silver_cnt = silver_df.count()
            quarantine_cnt = quarantine_df.count()
            gold_cnt = gold_df.agg(F.count("*")).collect()[0][0]
            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)

            return {
                "skipped": False,
                "input_events": num_events,
                "bronze_rows": bronze_cnt,
                "silver_rows": silver_cnt,
                "quarantine_rows": quarantine_cnt,
                "gold_window_rows": gold_cnt,
                "end_to_end_latency_ms": elapsed_ms,
                "throughput_events_per_sec": round(num_events / max(elapsed_ms / 1000.0, 1e-6), 1),
            }
    except Exception as exc:
        return {"skipped": True, "reason": str(exc)}
    finally:
        if spark is not None:
            spark.stop()


def _seed_sample_api_delta(delta_base: Path) -> None:
    now = datetime(2026, 12, 28, 12, 0, 0, tzinfo=UTC)
    categories = ["Electronics", "Fashion", "Home & Kitchen", "Beauty", "Sports", "Books"]
    rows_count = 60

    gold_table = pa.table(
        {
            "window_start": pa.array(
                [now - timedelta(minutes=i // 6) for i in range(rows_count)],
                type=pa.timestamp("us", tz="UTC"),
            ),
            "window_end": pa.array(
                [now - timedelta(minutes=(i // 6) - 1) for i in range(rows_count)],
                type=pa.timestamp("us", tz="UTC"),
            ),
            "category": [categories[i % len(categories)] for i in range(rows_count)],
            "total_events": pa.array([40] * rows_count, type=pa.int64()),
            "page_views": pa.array([20] * rows_count, type=pa.int64()),
            "add_to_carts": pa.array([10] * rows_count, type=pa.int64()),
            "checkouts": pa.array([6] * rows_count, type=pa.int64()),
            "purchases": pa.array([4] * rows_count, type=pa.int64()),
            "cart_abandonments": pa.array([3] * rows_count, type=pa.int64()),
            "payment_failures": pa.array([1] * rows_count, type=pa.int64()),
            "revenue": pa.array([450.0] * rows_count, type=pa.float64()),
            "avg_order_value": pa.array([112.5] * rows_count, type=pa.float64()),
            "active_sessions": pa.array([12] * rows_count, type=pa.int64()),
            "conversion_rate": pa.array([20.0] * rows_count, type=pa.float64()),
            "cart_abandonment_rate": pa.array([30.0] * rows_count, type=pa.float64()),
            "payment_failure_rate": pa.array([20.0] * rows_count, type=pa.float64()),
            "payment_failure_spike": pa.array([False] * rows_count, type=pa.bool_()),
            "updated_at": pa.array([now] * rows_count, type=pa.timestamp("us", tz="UTC")),
        }
    )
    write_deltalake(str(delta_base / "gold" / "metrics"), gold_table, mode="overwrite")

    quarantine_table = pa.table(
        {
            "event_id": [f"evt-q-{i}" for i in range(25)],
            "session_id": [f"sess-{i}" for i in range(25)],
            "user_id": [f"usr-{i}" for i in range(25)],
            "event_type": ["unknown_action"] * 25,
            "product_id": ["PROD-1001"] * 25,
            "category": ["Electronics"] * 25,
            "price": pa.array([-10.0] * 25, type=pa.float64()),
            "quantity": pa.array([1] * 25, type=pa.int32()),
            "country": ["US"] * 25,
            "device": ["mobile"] * 25,
            "event_timestamp": [now.isoformat()] * 25,
            "raw_payload": ["{}"] * 25,
            "failure_reason": ["non_positive_price, invalid_event_type"] * 25,
            "ingestion_timestamp": pa.array([now] * 25, type=pa.timestamp("us", tz="UTC")),
            "quarantined_at": pa.array([now] * 25, type=pa.timestamp("us", tz="UTC")),
        }
    )
    write_deltalake(str(delta_base / "quarantine"), quarantine_table, mode="overwrite")


def benchmark_api_queries(iterations: int) -> dict[str, Any]:
    """Measure FastAPI + DuckDB P50/P95 query latency across serving endpoints."""
    from api.config import Settings
    from api.main import create_app

    with tempfile.TemporaryDirectory() as tmp_dir:
        delta_base = Path(tmp_dir)
        _seed_sample_api_delta(delta_base)
        app = create_app(Settings(delta_base_path=delta_base, ai_provider="fallback"))
        client = TestClient(app)

        # Warm-up calls
        client.get("/api/metrics/overview")
        client.get("/api/metrics/categories?minutes=15")
        client.get("/api/quality/quarantine?limit=50")
        client.post("/api/ai/ask", json={"question": "Why did cart abandonment spike?"})

        endpoints = {
            "GET /api/metrics/overview": lambda: client.get("/api/metrics/overview"),
            "GET /api/metrics/categories": lambda: client.get("/api/metrics/categories?minutes=15"),
            "GET /api/quality/quarantine": lambda: client.get("/api/quality/quarantine?limit=50"),
            "POST /api/ai/ask (fallback)": lambda: client.post(
                "/api/ai/ask",
                json={"question": "Top performing category right now?"},
            ),
        }

        results: dict[str, dict[str, float]] = {}
        for name, call in endpoints.items():
            latencies_ms: list[float] = []
            for _ in range(iterations):
                t0 = time.perf_counter()
                resp = call()
                elapsed = (time.perf_counter() - t0) * 1000.0
                if resp.status_code != 200:
                    raise RuntimeError(f"Benchmark call failed ({name}): {resp.status_code}")
                latencies_ms.append(elapsed)

            results[name] = {
                "p50_ms": percentile(latencies_ms, 50),
                "p95_ms": percentile(latencies_ms, 95),
                "mean_ms": round(statistics.mean(latencies_ms), 2),
            }

        return {"iterations": iterations, "endpoints": results}


def build_arg_parser() -> argparse.ArgumentParser:
    """Create CLI parser for PulseLake benchmark suite."""
    parser = argparse.ArgumentParser(description="PulseLake Performance Benchmark Suite")
    parser.add_argument("--producer-events", type=int, default=10000)
    parser.add_argument("--spark-events", type=int, default=1000)
    parser.add_argument("--api-iterations", type=int, default=100)
    parser.add_argument("--skip-spark", action="store_true")
    parser.add_argument("--output-json", type=str, default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    """Run PulseLake benchmarks and print a formatted report."""
    if str(REPO_ROOT) not in sys.path:
        sys.path.insert(0, str(REPO_ROOT))
    args = build_arg_parser().parse_args(argv)

    print("=" * 64)
    print("PulseLake End-to-End Performance Benchmark")
    print("=" * 64)

    prod_res = benchmark_producer(args.producer_events)
    print(
        f"[Producer] {prod_res['events']} events -> "
        f"in-memory: {prod_res['in_memory_events_per_sec']} events/s | "
        f"JSONL sink: {prod_res['jsonl_sink_events_per_sec']} events/s"
    )

    if args.skip_spark:
        spark_res: dict[str, Any] = {"skipped": True, "reason": "--skip-spark requested"}
    else:
        spark_res = benchmark_medallion_pipeline(args.spark_events)

    if spark_res.get("skipped"):
        print(f"[Spark Medallion] Skipped ({spark_res['reason']})")
    else:
        print(
            f"[Spark Medallion] {spark_res['input_events']} events -> "
            f"Silver={spark_res['silver_rows']}, Quarantine={spark_res['quarantine_rows']}, "
            f"Gold windows={spark_res['gold_window_rows']} | "
            f"Latency={spark_res['end_to_end_latency_ms']} ms"
        )

    api_res = benchmark_api_queries(args.api_iterations)
    print(f"[DuckDB + FastAPI] ({api_res['iterations']} iterations per endpoint)")
    for name, metrics in api_res["endpoints"].items():
        print(
            f"  - {name:<30} P50={metrics['p50_ms']:>6.2f} ms | "
            f"P95={metrics['p95_ms']:>6.2f} ms | Mean={metrics['mean_ms']:>6.2f} ms"
        )

    report = {
        "producer": prod_res,
        "spark_medallion": spark_res,
        "duckdb_api": api_res,
    }
    if args.output_json:
        out_path = Path(args.output_json)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(f"Saved JSON report to {out_path}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
