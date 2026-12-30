"""Silver layer transformation, deduplication, and quarantine routing for PulseLake.

Reads the Bronze Delta stream, parses raw JSON event payloads, applies a 5-minute
watermark, deduplicates by `event_id`, validates business quality rules (`price > 0`,
valid `event_type`, non-null IDs, valid timestamp), and routes invalid records to
`data/delta/quarantine` with a `failure_reason` column while writing clean records to
`data/delta/silver`.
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
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from spark_jobs.spark_session import build_spark_session, get_delta_paths, wait_for_delta_table

logger = logging.getLogger("pulselake.spark.silver")

VALID_EVENT_TYPES: tuple[str, ...] = (
    "page_view",
    "add_to_cart",
    "checkout",
    "purchase",
    "cart_abandonment",
    "payment_failed",
)

RAW_EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("category", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("country", StringType(), True),
        StructField("device", StringType(), True),
        StructField("event_timestamp", StringType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)


def parse_bronze_events(bronze_df: DataFrame) -> DataFrame:
    """Parse JSON payloads from Bronze into typed event columns."""
    parsed = bronze_df.withColumn(
        "_parsed",
        F.from_json(
            F.col("raw_payload"),
            RAW_EVENT_SCHEMA,
            options={"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"},
        ),
    )
    return parsed.select(
        (F.col("_parsed").isNotNull() & F.col("_parsed._corrupt_record").isNull()).alias(
            "_parse_ok"
        ),
        F.col("_parsed.event_id").alias("event_id"),
        F.col("_parsed.session_id").alias("session_id"),
        F.col("_parsed.user_id").alias("user_id"),
        F.col("_parsed.event_type").alias("event_type"),
        F.col("_parsed.product_id").alias("product_id"),
        F.col("_parsed.category").alias("category"),
        F.col("_parsed.price").alias("price"),
        F.col("_parsed.quantity").alias("quantity"),
        F.col("_parsed.country").alias("country"),
        F.col("_parsed.device").alias("device"),
        F.col("_parsed.event_timestamp").alias("event_timestamp"),
        F.to_timestamp(F.col("_parsed.event_timestamp")).alias("event_ts"),
        F.col("raw_payload"),
        F.col("ingestion_timestamp"),
    )


def validate_events(parsed_df: DataFrame) -> DataFrame:
    """Attach `failure_reason` and `is_valid` columns based on Silver quality rules."""
    reasons = F.array_compact(
        F.array(
            F.when(~F.col("_parse_ok"), F.lit("malformed_json")),
            F.when(
                F.col("_parse_ok")
                & (F.col("event_id").isNull() | (F.trim(F.col("event_id")) == "")),
                F.lit("missing_event_id"),
            ),
            F.when(
                F.col("_parse_ok")
                & (F.col("session_id").isNull() | (F.trim(F.col("session_id")) == "")),
                F.lit("missing_session_id"),
            ),
            F.when(
                F.col("_parse_ok")
                & (F.col("user_id").isNull() | (F.trim(F.col("user_id")) == "")),
                F.lit("missing_user_id"),
            ),
            F.when(
                F.col("_parse_ok")
                & (F.col("product_id").isNull() | (F.trim(F.col("product_id")) == "")),
                F.lit("missing_product_id"),
            ),
            F.when(
                F.col("_parse_ok") & F.col("event_ts").isNull(),
                F.lit("invalid_event_timestamp"),
            ),
            F.when(
                F.col("_parse_ok")
                & (
                    F.col("event_type").isNull()
                    | (~F.col("event_type").isin(*VALID_EVENT_TYPES))
                ),
                F.lit("invalid_event_type"),
            ),
            F.when(
                F.col("_parse_ok") & F.col("price").isNull(),
                F.lit("null_price"),
            ),
            F.when(
                F.col("_parse_ok") & F.col("price").isNotNull() & (F.col("price") <= 0.0),
                F.lit("non_positive_price"),
            ),
            F.when(
                F.col("_parse_ok") & (F.col("quantity").isNull() | (F.col("quantity") <= 0)),
                F.lit("invalid_quantity"),
            ),
        )
    )

    return parsed_df.withColumn("failure_reason", F.array_join(reasons, ", ")).withColumn(
        "is_valid", F.size(reasons) == 0
    )


def split_silver_and_quarantine(
    bronze_df: DataFrame,
    watermark_delay: str = "5 minutes",
    deduplicate: bool = True,
) -> tuple[DataFrame, DataFrame]:
    """Transform Bronze rows into deduplicated Silver events and Quarantine records."""
    parsed = parse_bronze_events(bronze_df)
    validated = validate_events(parsed)

    silver_candidates = validated.filter(F.col("is_valid")).select(
        "event_id",
        "session_id",
        "user_id",
        "event_type",
        "product_id",
        F.coalesce(F.col("category"), F.lit("Unknown")).alias("category"),
        "price",
        "quantity",
        F.coalesce(F.col("country"), F.lit("UNKNOWN")).alias("country"),
        F.coalesce(F.col("device"), F.lit("unknown")).alias("device"),
        "event_timestamp",
        "event_ts",
        "ingestion_timestamp",
    )

    if deduplicate:
        silver_df = silver_candidates.withWatermark("event_ts", watermark_delay).dropDuplicates(
            ["event_id"]
        )
    else:
        silver_df = silver_candidates

    silver_df = silver_df.withColumn("processed_at", F.current_timestamp())

    quarantine_df = (
        validated.filter(~F.col("is_valid"))
        .select(
            "event_id",
            "session_id",
            "user_id",
            "event_type",
            "product_id",
            "category",
            "price",
            "quantity",
            "country",
            "device",
            "event_timestamp",
            "raw_payload",
            "failure_reason",
            "ingestion_timestamp",
        )
        .withColumn("quarantined_at", F.current_timestamp())
    )

    return silver_df, quarantine_df


def start_silver_streams(
    spark: SparkSession,
    bronze_path: str | Path | None = None,
    silver_path: str | Path | None = None,
    quarantine_path: str | Path | None = None,
    silver_checkpoint: str | Path | None = None,
    quarantine_checkpoint: str | Path | None = None,
    watermark_delay: str = "5 minutes",
    trigger_seconds: int = 5,
    once: bool = False,
    wait_timeout: float = 60.0,
) -> tuple[StreamingQuery, StreamingQuery]:
    """Start Silver and Quarantine streaming queries from Bronze Delta."""
    paths = get_delta_paths()
    src_bronze = Path(bronze_path or paths["bronze"])
    dst_silver = Path(silver_path or paths["silver"])
    dst_quarantine = Path(quarantine_path or paths["quarantine"])
    ckpt_silver = Path(silver_checkpoint or paths["checkpoint_silver"])
    ckpt_quarantine = Path(quarantine_checkpoint or paths["checkpoint_quarantine"])

    if not wait_for_delta_table(src_bronze, timeout_seconds=wait_timeout):
        raise FileNotFoundError(
            f"Bronze Delta table not found at '{src_bronze}'. Run bronze_ingest.py first."
        )

    for folder in (dst_silver, dst_quarantine, ckpt_silver, ckpt_quarantine):
        folder.mkdir(parents=True, exist_ok=True)

    bronze_stream = spark.readStream.format("delta").load(str(src_bronze))
    silver_df, quarantine_df = split_silver_and_quarantine(
        bronze_stream,
        watermark_delay=watermark_delay,
        deduplicate=True,
    )

    def _configure_writer(df: DataFrame, checkpoint: Path) -> object:
        writer = (
            df.writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", str(checkpoint))
            .option("mergeSchema", "true")
        )
        if once:
            return writer.trigger(availableNow=True)
        return writer.trigger(processingTime=f"{trigger_seconds} seconds")

    silver_query = _configure_writer(silver_df, ckpt_silver).start(str(dst_silver))
    quarantine_query = _configure_writer(quarantine_df, ckpt_quarantine).start(str(dst_quarantine))
    logger.info("Silver stream -> %s | Quarantine stream -> %s", dst_silver, dst_quarantine)
    return silver_query, quarantine_query


def build_arg_parser() -> argparse.ArgumentParser:
    """Build CLI argument parser for Silver transformations."""
    paths = get_delta_paths()
    parser = argparse.ArgumentParser(description="PulseLake Silver Transformation & Quarantine")
    parser.add_argument("--bronze-path", default=str(paths["bronze"]))
    parser.add_argument("--silver-path", default=str(paths["silver"]))
    parser.add_argument("--quarantine-path", default=str(paths["quarantine"]))
    parser.add_argument("--silver-checkpoint", default=str(paths["checkpoint_silver"]))
    parser.add_argument("--quarantine-checkpoint", default=str(paths["checkpoint_quarantine"]))
    parser.add_argument("--watermark", default="5 minutes")
    parser.add_argument("--trigger-seconds", type=int, default=5)
    parser.add_argument("--wait-timeout", type=float, default=60.0)
    parser.add_argument(
        "--once",
        action="store_true",
        help="Process all available Bronze rows and exit.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for Silver transformation streams."""
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    args = build_arg_parser().parse_args(argv)
    spark = build_spark_session(app_name="PulseLake-SilverTransform", include_kafka=False)
    silver_q, quarantine_q = start_silver_streams(
        spark=spark,
        bronze_path=args.bronze_path,
        silver_path=args.silver_path,
        quarantine_path=args.quarantine_path,
        silver_checkpoint=args.silver_checkpoint,
        quarantine_checkpoint=args.quarantine_checkpoint,
        watermark_delay=args.watermark,
        trigger_seconds=args.trigger_seconds,
        once=args.once,
        wait_timeout=args.wait_timeout,
    )
    try:
        if args.once:
            silver_q.awaitTermination()
            quarantine_q.awaitTermination()
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        logger.info("Stopping Silver and Quarantine streams...")
        silver_q.stop()
        quarantine_q.stop()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
