"""Shared SparkSession and Delta Lake path helpers for PulseLake."""

from __future__ import annotations

import os
import time
from pathlib import Path

from pyspark.sql import SparkSession

SPARK_VERSION = "3.5.5"
DELTA_SPARK_VERSION = "3.3.2"
DELTA_PACKAGE = f"io.delta:delta-spark_2.12:{DELTA_SPARK_VERSION}"
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}"

DEFAULT_KAFKA_BOOTSTRAP_SERVERS = "localhost:19092"
DEFAULT_TOPIC = "ecommerce_events"
DEFAULT_DELTA_BASE_PATH = Path("data/delta")
DEFAULT_CHECKPOINT_BASE_PATH = Path("data/checkpoints")
JAVA_OPENS_FLAGS = (
    "--add-opens=java.base/java.lang=ALL-UNNAMED "
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED "
    "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED "
    "--add-opens=java.base/java.io=ALL-UNNAMED "
    "--add-opens=java.base/java.net=ALL-UNNAMED "
    "--add-opens=java.base/java.nio=ALL-UNNAMED "
    "--add-opens=java.base/java.util=ALL-UNNAMED "
    "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED "
    "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED"
)


def get_kafka_bootstrap_servers() -> str:
    """Return Kafka bootstrap servers from env or Phase 1 host default."""
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_KAFKA_BOOTSTRAP_SERVERS)


def get_delta_paths(
    delta_base: str | Path | None = None,
    checkpoint_base: str | Path | None = None,
) -> dict[str, Path]:
    """Resolve standard Medallion table and checkpoint paths."""
    base = Path(delta_base or os.getenv("DELTA_BASE_PATH", str(DEFAULT_DELTA_BASE_PATH)))
    ckpt = Path(
        checkpoint_base or os.getenv("DELTA_CHECKPOINT_PATH", str(DEFAULT_CHECKPOINT_BASE_PATH))
    )
    return {
        "base": base,
        "local_events": base / "local_events.jsonl",
        "bronze": base / "bronze",
        "silver": base / "silver",
        "quarantine": base / "quarantine",
        "gold_metrics": base / "gold" / "metrics",
        "checkpoint_bronze": ckpt / "bronze",
        "checkpoint_silver": ckpt / "silver",
        "checkpoint_quarantine": ckpt / "quarantine",
        "checkpoint_gold": ckpt / "gold_metrics",
    }


def build_spark_session(
    app_name: str,
    master: str | None = None,
    include_kafka: bool = True,
    include_delta: bool = True,
    extra_configs: dict[str, str] | None = None,
) -> SparkSession:
    """Build a SparkSession configured for Delta Lake and optional Kafka streaming."""
    os.environ.setdefault("JDK_JAVA_OPTIONS", JAVA_OPENS_FLAGS)

    packages: list[str] = []
    if include_delta:
        packages.append(DELTA_PACKAGE)
    if include_kafka:
        packages.append(KAFKA_PACKAGE)

    builder = SparkSession.builder.appName(app_name)
    if packages:
        builder = builder.config("spark.jars.packages", ",".join(packages))
    if include_delta:
        builder = builder.config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        ).config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )

    builder = (
        builder.config(
            "spark.sql.shuffle.partitions",
            os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"),
        )
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .config("spark.ui.enabled", os.getenv("SPARK_UI_ENABLED", "false"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "1g"))
    )

    resolved_master = master or os.getenv("SPARK_MASTER")
    if resolved_master:
        builder = builder.master(resolved_master)

    if extra_configs:
        for key, value in extra_configs.items():
            builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark


def wait_for_delta_table(
    delta_path: str | Path,
    timeout_seconds: float = 60.0,
    poll_interval: float = 2.0,
) -> bool:
    """Wait until `_delta_log` exists for `delta_path`, returning True if found."""
    target = Path(delta_path) / "_delta_log"
    deadline = time.monotonic() + max(timeout_seconds, 0.0)
    while not target.is_dir():
        if time.monotonic() >= deadline:
            return False
        time.sleep(poll_interval)
    return True
