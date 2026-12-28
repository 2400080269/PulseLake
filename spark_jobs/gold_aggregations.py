"""Gold layer 1-minute tumbling window aggregations for PulseLake.

Reads the clean, deduplicated Silver Delta stream and computes real-time windowed
business metrics (`revenue_by_category`, `conversion_funnel`, `cart_abandonment_rate`,
and `payment_failure_spikes`) into `data/delta/gold/metrics`.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from spark_jobs.spark_session import build_spark_session, get_delta_paths, wait_for_delta_table

logger = logging.getLogger("pulselake.spark.gold")


def compute_gold_metrics(
    silver_df: DataFrame,
    window_duration: str = "1 minute",
    watermark_delay: str = "5 minutes",
    use_watermark: bool = True,
) -> DataFrame:
    """Compute 1-minute tumbling window e-commerce KPIs grouped by category."""
    base_df = silver_df.withColumn("category", F.coalesce(F.col("category"), F.lit("Unknown")))
    if use_watermark:
        base_df = base_df.withWatermark("event_ts", watermark_delay)

    aggregated = base_df.groupBy(
        F.window(F.col("event_ts"), window_duration).alias("time_window"),
        F.col("category"),
    ).agg(
        F.count("*").cast("long").alias("total_events"),
        F.sum(F.when(F.col("event_type") == "page_view", 1).otherwise(0))
        .cast("long")
        .alias("page_views"),
        F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0))
        .cast("long")
        .alias("add_to_carts"),
        F.sum(F.when(F.col("event_type") == "checkout", 1).otherwise(0))
        .cast("long")
        .alias("checkouts"),
        F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0))
        .cast("long")
        .alias("purchases"),
        F.sum(F.when(F.col("event_type") == "cart_abandonment", 1).otherwise(0))
        .cast("long")
        .alias("cart_abandonments"),
        F.sum(F.when(F.col("event_type") == "payment_failed", 1).otherwise(0))
        .cast("long")
        .alias("payment_failures"),
        F.round(
            F.sum(
                F.when(
                    F.col("event_type") == "purchase",
                    F.col("price") * F.col("quantity"),
                ).otherwise(0.0)
            ),
            2,
        ).alias("revenue"),
        F.approx_count_distinct("session_id", rsd=0.05).cast("long").alias("active_sessions"),
    )

    return aggregated.select(
        F.col("time_window.start").alias("window_start"),
        F.col("time_window.end").alias("window_end"),
        F.col("category"),
        F.col("total_events"),
        F.col("page_views"),
        F.col("add_to_carts"),
        F.col("checkouts"),
        F.col("purchases"),
        F.col("cart_abandonments"),
        F.col("payment_failures"),
        F.col("revenue"),
        F.when(
            F.col("purchases") > 0,
            F.round(F.col("revenue") / F.col("purchases"), 2),
        )
        .otherwise(0.0)
        .alias("avg_order_value"),
        F.col("active_sessions"),
        F.when(
            F.col("page_views") > 0,
            F.round((F.col("purchases") / F.col("page_views")) * 100.0, 2),
        )
        .otherwise(0.0)
        .alias("conversion_rate"),
        F.when(
            F.col("add_to_carts") > 0,
            F.round(
                F.least(
                    (F.col("cart_abandonments") / F.col("add_to_carts")) * 100.0,
                    F.lit(100.0),
                ),
                2,
            ),
        )
        .otherwise(0.0)
        .alias("cart_abandonment_rate"),
        F.when(
            (F.col("purchases") + F.col("payment_failures")) > 0,
            F.round(
                (F.col("payment_failures") / (F.col("purchases") + F.col("payment_failures")))
                * 100.0,
                2,
            ),
        )
        .otherwise(0.0)
        .alias("payment_failure_rate"),
        (
            (
                F.when(
                    (F.col("purchases") + F.col("payment_failures")) > 0,
                    (F.col("payment_failures") / (F.col("purchases") + F.col("payment_failures")))
                    * 100.0,
                ).otherwise(0.0)
                >= 25.0
            )
            & (F.col("payment_failures") >= 2)
        ).alias("payment_failure_spike"),
        F.current_timestamp().alias("updated_at"),
    )


def start_gold_stream(
    spark: SparkSession,
    silver_path: str | Path | None = None,
    output_path: str | Path | None = None,
    checkpoint_path: str | Path | None = None,
    window_duration: str = "1 minute",
    trigger_seconds: int = 5,
    once: bool = False,
    wait_timeout: float = 60.0,
) -> StreamingQuery:
    """Start the Gold windowed aggregation stream writing to Delta Lake."""
    paths = get_delta_paths()
    src_silver = Path(silver_path or paths["silver"])
    dst_gold = Path(output_path or paths["gold_metrics"])
    ckpt_gold = Path(checkpoint_path or paths["checkpoint_gold"])

    if not wait_for_delta_table(src_silver, timeout_seconds=wait_timeout):
        raise FileNotFoundError(
            f"Silver Delta table not found at '{src_silver}'. Run silver_transform.py first."
        )

    dst_gold.mkdir(parents=True, exist_ok=True)
    ckpt_gold.mkdir(parents=True, exist_ok=True)

    silver_stream = spark.readStream.format("delta").load(str(src_silver))
    gold_df = compute_gold_metrics(silver_stream, window_duration=window_duration)

    writer = (
        gold_df.writeStream.format("delta")
        .outputMode("complete")
        .option("checkpointLocation", str(ckpt_gold))
        .option("mergeSchema", "true")
    )
    if once:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=f"{trigger_seconds} seconds")

    logger.info("Gold aggregations stream -> %s", dst_gold)
    return writer.start(str(dst_gold))


def build_arg_parser() -> argparse.ArgumentParser:
    """Build CLI argument parser for Gold aggregations."""
    paths = get_delta_paths()
    parser = argparse.ArgumentParser(description="PulseLake Gold Windowed Aggregations")
    parser.add_argument("--silver-path", default=str(paths["silver"]))
    parser.add_argument("--output-path", default=str(paths["gold_metrics"]))
    parser.add_argument("--checkpoint-path", default=str(paths["checkpoint_gold"]))
    parser.add_argument("--window", default="1 minute")
    parser.add_argument("--trigger-seconds", type=int, default=5)
    parser.add_argument("--wait-timeout", type=float, default=60.0)
    parser.add_argument(
        "--once",
        action="store_true",
        help="Compute available Gold aggregates and exit.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for Gold streaming aggregations."""
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    args = build_arg_parser().parse_args(argv)
    spark = build_spark_session(app_name="PulseLake-GoldAggregations", include_kafka=False)
    query = start_gold_stream(
        spark=spark,
        silver_path=args.silver_path,
        output_path=args.output_path,
        checkpoint_path=args.checkpoint_path,
        window_duration=args.window,
        trigger_seconds=args.trigger_seconds,
        once=args.once,
        wait_timeout=args.wait_timeout,
    )
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Stopping Gold aggregations stream...")
        query.stop()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
