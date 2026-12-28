"""Bronze layer streaming ingestion for PulseLake.

Reads raw e-commerce event JSON payloads from Redpanda/Kafka (`ecommerce_events`)
or a local JSONL file (`data/delta/local_events.jsonl`), attaches ingestion metadata,
and writes append-only records to the Bronze Delta table with checkpointing.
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

from spark_jobs.spark_session import (
    DEFAULT_TOPIC,
    build_spark_session,
    get_delta_paths,
    get_kafka_bootstrap_servers,
)

logger = logging.getLogger("pulselake.spark.bronze")


def build_bronze_dataframe(raw_df: DataFrame, source_mode: str) -> DataFrame:
    """Standardize raw Kafka or local JSONL rows into the Bronze Delta schema."""
    if source_mode == "kafka":
        standardized = raw_df.select(
            F.col("key").cast("string").alias("event_key"),
            F.col("value").cast("string").alias("raw_payload"),
            F.col("topic").cast("string").alias("topic"),
            F.col("partition").cast("int").alias("partition"),
            F.col("offset").cast("long").alias("offset"),
            F.col("timestamp").cast("timestamp").alias("kafka_timestamp"),
        )
    elif source_mode == "local":
        standardized = raw_df.select(
            F.lit(None).cast("string").alias("event_key"),
            F.col("value").cast("string").alias("raw_payload"),
            F.lit("local_file").alias("topic"),
            F.lit(0).cast("int").alias("partition"),
            F.monotonically_increasing_id().cast("long").alias("offset"),
            F.current_timestamp().alias("kafka_timestamp"),
        )
    else:
        raise ValueError(f"Unsupported source_mode: {source_mode}")

    return (
        standardized.filter(
            F.col("raw_payload").isNotNull() & (F.trim(F.col("raw_payload")) != "")
        )
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source", F.lit(source_mode))
    )


def read_kafka_stream(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    starting_offsets: str = "earliest",
) -> DataFrame:
    """Create a Kafka Structured Streaming DataFrame."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )


def read_local_stream(spark: SparkSession, local_path: str | Path) -> DataFrame:
    """Create a file-based Structured Streaming DataFrame from local JSONL."""
    target = Path(local_path)
    if target.suffix:
        watch_dir = target.parent
        glob_filter = target.name
    else:
        watch_dir = target
        glob_filter = "*.jsonl"

    watch_dir.mkdir(parents=True, exist_ok=True)
    return (
        spark.readStream.format("text")
        .option("pathGlobFilter", glob_filter)
        .load(str(watch_dir))
    )


def start_bronze_stream(
    spark: SparkSession,
    source_mode: str = "kafka",
    bootstrap_servers: str | None = None,
    topic: str = DEFAULT_TOPIC,
    starting_offsets: str = "earliest",
    local_path: str | Path | None = None,
    output_path: str | Path | None = None,
    checkpoint_path: str | Path | None = None,
    trigger_seconds: int = 5,
    once: bool = False,
) -> StreamingQuery:
    """Configure and start the Bronze ingestion streaming query."""
    paths = get_delta_paths()
    resolved_output = Path(output_path or paths["bronze"])
    resolved_checkpoint = Path(checkpoint_path or paths["checkpoint_bronze"])
    resolved_output.mkdir(parents=True, exist_ok=True)
    resolved_checkpoint.mkdir(parents=True, exist_ok=True)

    if source_mode == "kafka":
        servers = bootstrap_servers or get_kafka_bootstrap_servers()
        logger.info("Bronze reading from Kafka %s topic='%s'", servers, topic)
        raw_df = read_kafka_stream(
            spark=spark,
            bootstrap_servers=servers,
            topic=topic,
            starting_offsets=starting_offsets,
        )
    elif source_mode == "local":
        src_path = Path(local_path or paths["local_events"])
        logger.info("Bronze reading from local JSONL path='%s'", src_path)
        raw_df = read_local_stream(spark=spark, local_path=src_path)
    else:
        raise ValueError(f"Unsupported source_mode: {source_mode}")

    bronze_df = build_bronze_dataframe(raw_df, source_mode=source_mode)
    writer = (
        bronze_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", str(resolved_checkpoint))
        .option("mergeSchema", "true")
    )
    if once:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=f"{trigger_seconds} seconds")

    return writer.start(str(resolved_output))


def build_arg_parser() -> argparse.ArgumentParser:
    """Build CLI argument parser for Bronze ingestion."""
    paths = get_delta_paths()
    parser = argparse.ArgumentParser(description="PulseLake Bronze Delta Ingestion")
    parser.add_argument(
        "--source-mode",
        choices=["kafka", "local"],
        default="kafka",
        help="Input stream source: 'kafka' (Redpanda) or 'local' (JSONL file).",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=get_kafka_bootstrap_servers(),
        help="Kafka/Redpanda bootstrap servers.",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC_EVENTS", DEFAULT_TOPIC),
        help="Kafka topic to subscribe to.",
    )
    parser.add_argument(
        "--starting-offsets",
        choices=["earliest", "latest"],
        default="earliest",
        help="Kafka starting offsets on initial run.",
    )
    parser.add_argument(
        "--local-path",
        default=str(paths["local_events"]),
        help="Local JSONL file or directory path for --source-mode local.",
    )
    parser.add_argument(
        "--output-path",
        default=str(paths["bronze"]),
        help="Target Bronze Delta table path.",
    )
    parser.add_argument(
        "--checkpoint-path",
        default=str(paths["checkpoint_bronze"]),
        help="Streaming checkpoint path.",
    )
    parser.add_argument(
        "--trigger-seconds",
        type=int,
        default=5,
        help="Micro-batch trigger interval in seconds.",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Process all currently available records and exit (availableNow trigger).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for Bronze streaming ingestion."""
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    args = build_arg_parser().parse_args(argv)
    spark = build_spark_session(
        app_name="PulseLake-BronzeIngest",
        include_kafka=(args.source_mode == "kafka"),
    )
    query = start_bronze_stream(
        spark=spark,
        source_mode=args.source_mode,
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        starting_offsets=args.starting_offsets,
        local_path=args.local_path,
        output_path=args.output_path,
        checkpoint_path=args.checkpoint_path,
        trigger_seconds=args.trigger_seconds,
        once=args.once,
    )
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Stopping Bronze stream...")
        query.stop()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
