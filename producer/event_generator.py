"""Realistic e-commerce clickstream and order event producer for PulseLake.

Simulates concurrent user sessions progressing through realistic conversion funnels
(`page_view -> add_to_cart -> checkout -> purchase` with `cart_abandonment` and
`payment_failed` drop-offs) and intentionally injects configurable data quality
anomalies (~5% by default) for the Silver Medallion layer to catch and quarantine.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import random
import signal
import sys
import threading
import time
import uuid
from collections import Counter, deque
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

from faker import Faker

logger = logging.getLogger("pulselake.producer")

DEFAULT_BOOTSTRAP_SERVERS = "localhost:19092"
DEFAULT_TOPIC = "ecommerce_events"
DEFAULT_LOCAL_FILE = Path("data/delta/local_events.jsonl")
DEFAULT_RATE = 5.0
DEFAULT_ANOMALY_RATE = 0.05

VALID_EVENT_TYPES: tuple[str, ...] = (
    "page_view",
    "add_to_cart",
    "checkout",
    "purchase",
    "cart_abandonment",
    "payment_failed",
)

INVALID_EVENT_TYPES: tuple[str, ...] = (
    "unknown_action",
    "corrupt_ping",
    "refund_error",
    "",
)

EVENT_SCHEMA_FIELDS: tuple[str, ...] = (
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
)

COUNTRIES: tuple[str, ...] = ("US", "IN", "GB", "DE", "CA", "AU", "SG")
COUNTRY_WEIGHTS: tuple[float, ...] = (0.35, 0.22, 0.12, 0.10, 0.09, 0.07, 0.05)

DEVICES: tuple[str, ...] = ("mobile", "desktop", "tablet")
DEVICE_WEIGHTS: tuple[float, ...] = (0.58, 0.34, 0.08)

ANOMALY_TYPES: tuple[str, ...] = (
    "duplicate_event_id",
    "negative_price",
    "null_price",
    "invalid_event_type",
    "late_timestamp",
)


@dataclass(frozen=True)
class Product:
    """Catalog product item."""

    product_id: str
    category: str
    base_price: float


PRODUCT_CATALOG: tuple[Product, ...] = (
    Product("PROD-1001", "Electronics", 299.99),
    Product("PROD-1002", "Electronics", 799.00),
    Product("PROD-1003", "Electronics", 149.50),
    Product("PROD-1004", "Electronics", 59.99),
    Product("PROD-2001", "Fashion", 49.99),
    Product("PROD-2002", "Fashion", 89.50),
    Product("PROD-2003", "Fashion", 129.00),
    Product("PROD-2004", "Fashion", 34.99),
    Product("PROD-3001", "Home & Kitchen", 79.99),
    Product("PROD-3002", "Home & Kitchen", 219.00),
    Product("PROD-3003", "Home & Kitchen", 39.50),
    Product("PROD-3004", "Home & Kitchen", 114.99),
    Product("PROD-4001", "Beauty", 24.99),
    Product("PROD-4002", "Beauty", 54.00),
    Product("PROD-4003", "Beauty", 38.50),
    Product("PROD-4004", "Beauty", 72.00),
    Product("PROD-5001", "Sports", 64.99),
    Product("PROD-5002", "Sports", 189.00),
    Product("PROD-5003", "Sports", 42.00),
    Product("PROD-5004", "Sports", 259.99),
    Product("PROD-6001", "Books", 18.99),
    Product("PROD-6002", "Books", 29.99),
    Product("PROD-6003", "Books", 14.50),
    Product("PROD-6004", "Books", 44.00),
)


@dataclass
class UserSession:
    """Tracks the state of a simulated user funnel session."""

    session_id: str
    user_id: str
    country: str
    device: str
    product: Product
    quantity: int
    next_step: str = "page_view"
    page_views_remaining: int = 1
    finished: bool = False


@dataclass
class GeneratorStats:
    """Telemetry counters for generated events and anomalies."""

    total_emitted: int = 0
    clean_events: int = 0
    anomalies_injected: int = 0
    event_type_counts: Counter[str] = field(default_factory=Counter)
    anomaly_counts: Counter[str] = field(default_factory=Counter)


class EventSink(Protocol):
    """Protocol for streaming destinations (Kafka or local JSONL)."""

    def send(self, event: dict[str, Any]) -> None:
        """Emit a single JSON-serializable event dictionary."""

    def flush(self) -> None:
        """Flush buffered events."""

    def close(self) -> None:
        """Release underlying sink resources."""


class LocalJsonlSink:
    """Writes events as newline-delimited JSON (JSONL) for offline/local runs."""

    def __init__(self, file_path: str | Path) -> None:
        self.file_path = Path(file_path)
        self.file_path.parent.mkdir(parents=True, exist_ok=True)
        self._handle = self.file_path.open("a", encoding="utf-8")

    def send(self, event: dict[str, Any]) -> None:
        self._handle.write(json.dumps(event, separators=(",", ":")) + "\n")

    def flush(self) -> None:
        if not self._handle.closed:
            self._handle.flush()

    def close(self) -> None:
        if not self._handle.closed:
            self._handle.flush()
            self._handle.close()

    def __enter__(self) -> LocalJsonlSink:
        return self

    def __exit__(self, *_args: Any) -> None:
        self.close()


class KafkaEventSink:
    """Publishes JSON events to Redpanda/Kafka partitioned by session_id."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        producer_factory: Callable[..., Any] | None = None,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic

        if producer_factory is None:
            from kafka import KafkaProducer  # Lazy import so local mode needs no broker client.

            producer_factory = KafkaProducer

        servers = [s.strip() for s in bootstrap_servers.split(",") if s.strip()]
        if not servers:
            raise ValueError("bootstrap_servers must contain at least one host:port entry")
        self._producer = producer_factory(
            bootstrap_servers=servers,
            value_serializer=lambda payload: json.dumps(payload, separators=(",", ":")).encode(
                "utf-8"
            ),
            key_serializer=lambda key: key.encode("utf-8") if key is not None else None,
            acks="all",
            retries=3,
            linger_ms=10,
        )

    def send(self, event: dict[str, Any]) -> None:
        key = str(event.get("session_id", ""))
        self._producer.send(self.topic, key=key, value=event)

    def flush(self) -> None:
        self._producer.flush()

    def close(self) -> None:
        self._producer.flush()
        self._producer.close()


def format_utc_timestamp(dt: datetime) -> str:
    """Format a datetime as ISO-8601 UTC with trailing 'Z'."""
    utc_dt = dt.astimezone(UTC)
    return utc_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class EcommerceEventGenerator:
    """Generates realistic multi-step e-commerce sessions with controlled dirty data."""

    def __init__(
        self,
        anomaly_rate: float = DEFAULT_ANOMALY_RATE,
        max_active_sessions: int = 25,
        user_pool_size: int = 500,
        seed: int | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if not 0.0 <= anomaly_rate <= 1.0:
            raise ValueError(f"anomaly_rate must be between 0.0 and 1.0, got {anomaly_rate}")
        if max_active_sessions < 1:
            raise ValueError("max_active_sessions must be >= 1")

        self.anomaly_rate = anomaly_rate
        self.max_active_sessions = max_active_sessions
        self._rng = random.Random(seed)
        self._clock = clock or (lambda: datetime.now(UTC))

        faker = Faker()
        if seed is not None:
            faker.seed_instance(seed)

        # Pre-generate a deterministic user pool once to sustain high event rates.
        self._users: list[tuple[str, str, str]] = []
        for idx in range(1, user_pool_size + 1):
            user_id = f"usr_{idx:05d}_{faker.lexify('????').lower()}"
            country = self._rng.choices(COUNTRIES, weights=COUNTRY_WEIGHTS, k=1)[0]
            device = self._rng.choices(DEVICES, weights=DEVICE_WEIGHTS, k=1)[0]
            self._users.append((user_id, country, device))

        self._active_sessions: list[UserSession] = []
        self._recent_event_ids: deque[str] = deque(maxlen=250)
        self.stats = GeneratorStats()

    def _new_session(self) -> UserSession:
        user_id, country, device = self._rng.choice(self._users)
        product = self._rng.choice(PRODUCT_CATALOG)
        return UserSession(
            session_id=f"sess_{uuid.UUID(int=self._rng.getrandbits(128)).hex[:12]}",
            user_id=user_id,
            country=country,
            device=device,
            product=product,
            quantity=self._rng.randint(1, 3),
            next_step="page_view",
            page_views_remaining=self._rng.choices([1, 2, 3], weights=[0.6, 0.3, 0.1], k=1)[0],
        )

    def _advance_session(self, session: UserSession) -> str:
        """Emit the current funnel event for `session` and transition to its next state."""
        current_event = session.next_step

        if current_event == "page_view":
            session.page_views_remaining -= 1
            if session.page_views_remaining > 0:
                # Browsing another product before deciding on cart action.
                session.product = self._rng.choice(PRODUCT_CATALOG)
                session.next_step = "page_view"
            elif self._rng.random() < 0.58:
                session.next_step = "add_to_cart"
            else:
                session.finished = True
        elif current_event == "add_to_cart":
            if self._rng.random() < 0.65:
                session.next_step = "checkout"
            else:
                session.next_step = "cart_abandonment"
        elif current_event == "checkout":
            roll = self._rng.random()
            if roll < 0.72:
                session.next_step = "purchase"
            elif roll < 0.87:
                session.next_step = "payment_failed"
            else:
                session.next_step = "cart_abandonment"
        else:
            # Terminal funnel states: purchase, cart_abandonment, payment_failed
            session.finished = True

        return current_event

    def _pick_session(self) -> UserSession:
        while len(self._active_sessions) < self.max_active_sessions:
            self._active_sessions.append(self._new_session())

        idx = self._rng.randrange(len(self._active_sessions))
        session = self._active_sessions[idx]
        return session

    def _cleanup_finished_sessions(self) -> None:
        self._active_sessions = [s for s in self._active_sessions if not s.finished]

    def _build_clean_event(self, session: UserSession, event_type: str) -> dict[str, Any]:
        event_id = str(uuid.UUID(int=self._rng.getrandbits(128)))
        # Keep page_view quantity=1; cart/order events use session quantity.
        quantity = 1 if event_type == "page_view" else session.quantity
        # Small realistic price variance (+/- 5%) to simulate discounts/dynamic pricing.
        unit_price = round(session.product.base_price * self._rng.uniform(0.95, 1.05), 2)

        return {
            "event_id": event_id,
            "session_id": session.session_id,
            "user_id": session.user_id,
            "event_type": event_type,
            "product_id": session.product.product_id,
            "category": session.product.category,
            "price": unit_price,
            "quantity": quantity,
            "country": session.country,
            "device": session.device,
            "event_timestamp": format_utc_timestamp(self._clock()),
        }

    def _inject_anomaly(self, event: dict[str, Any]) -> tuple[dict[str, Any], str]:
        """Mutate `event` in-place copy with one of the configured data quality anomalies."""
        corrupted = dict(event)
        candidates = list(ANOMALY_TYPES)
        if not self._recent_event_ids:
            candidates.remove("duplicate_event_id")

        anomaly_kind = self._rng.choice(candidates)

        if anomaly_kind == "duplicate_event_id":
            corrupted["event_id"] = self._rng.choice(self._recent_event_ids)
        elif anomaly_kind == "negative_price":
            corrupted["price"] = -round(self._rng.uniform(5.0, 250.0), 2)
        elif anomaly_kind == "null_price":
            corrupted["price"] = None
        elif anomaly_kind == "invalid_event_type":
            corrupted["event_type"] = self._rng.choice(INVALID_EVENT_TYPES)
        elif anomaly_kind == "late_timestamp":
            delay_seconds = self._rng.randint(120, 300)
            late_dt = self._clock() - timedelta(seconds=delay_seconds)
            corrupted["event_timestamp"] = format_utc_timestamp(late_dt)

        return corrupted, anomaly_kind

    def next_event(self) -> dict[str, Any]:
        """Generate the next event across active simulated sessions."""
        session = self._pick_session()
        event_type = self._advance_session(session)
        event = self._build_clean_event(session, event_type)
        self._cleanup_finished_sessions()

        is_anomaly = self._rng.random() < self.anomaly_rate
        if is_anomaly:
            event, anomaly_kind = self._inject_anomaly(event)
            self.stats.anomalies_injected += 1
            self.stats.anomaly_counts[anomaly_kind] += 1
        else:
            self._recent_event_ids.append(event["event_id"])
            self.stats.clean_events += 1

        self.stats.total_emitted += 1
        self.stats.event_type_counts[str(event["event_type"])] += 1
        return event


def run_producer(
    sink: EventSink,
    generator: EcommerceEventGenerator,
    rate: float = DEFAULT_RATE,
    max_events: int | None = None,
    log_interval_sec: float = 5.0,
) -> GeneratorStats:
    """Stream events to `sink` at `rate` events/second until `max_events` or interrupt."""
    if rate < 0:
        raise ValueError(f"rate must be >= 0, got {rate}")
    if max_events is not None and max_events < 0:
        raise ValueError(f"max_events must be >= 0, got {max_events}")

    stop_requested = False

    def _handle_signal(_signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        stop_requested = True

    is_main_thread = threading.current_thread() is threading.main_thread()
    previous_sigint = signal.getsignal(signal.SIGINT) if is_main_thread else None
    if is_main_thread:
        signal.signal(signal.SIGINT, _handle_signal)

    start_time = time.monotonic()
    last_log_time = start_time
    interval = (1.0 / rate) if rate > 0 else 0.0

    try:
        while not stop_requested:
            if max_events is not None and generator.stats.total_emitted >= max_events:
                break

            event = generator.next_event()
            sink.send(event)

            now = time.monotonic()
            if now - last_log_time >= log_interval_sec:
                sink.flush()
                elapsed = max(now - start_time, 1e-6)
                eps = generator.stats.total_emitted / elapsed
                logger.info(
                    "Emitted %d events (%.1f/sec) | clean=%d | anomalies=%d",
                    generator.stats.total_emitted,
                    eps,
                    generator.stats.clean_events,
                    generator.stats.anomalies_injected,
                )
                last_log_time = now

            if interval > 0:
                target_time = start_time + generator.stats.total_emitted * interval
                sleep_for = target_time - time.monotonic()
                if sleep_for > 0:
                    time.sleep(sleep_for)
    except KeyboardInterrupt:
        pass
    finally:
        if is_main_thread and previous_sigint is not None:
            signal.signal(signal.SIGINT, previous_sigint)
        sink.close()

    return generator.stats


def build_arg_parser() -> argparse.ArgumentParser:
    """Create the CLI argument parser for the e-commerce event producer."""
    parser = argparse.ArgumentParser(
        description="PulseLake Real-Time E-Commerce Clickstream & Order Event Producer",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=DEFAULT_RATE,
        help=f"Target throughput in events/sec (0 = unthrottled, default: {DEFAULT_RATE})",
    )
    parser.add_argument(
        "--bootstrap-servers",
        type=str,
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS),
        help=f"Redpanda/Kafka bootstrap servers (default: {DEFAULT_BOOTSTRAP_SERVERS})",
    )
    parser.add_argument(
        "--topic",
        type=str,
        default=os.getenv("KAFKA_TOPIC_EVENTS", DEFAULT_TOPIC),
        help=f"Target Kafka topic name (default: {DEFAULT_TOPIC})",
    )
    parser.add_argument(
        "--local-file",
        nargs="?",
        const=str(DEFAULT_LOCAL_FILE),
        default=None,
        help=(
            "Write JSONL locally instead of Kafka. Optionally pass a path "
            f"(default: {DEFAULT_LOCAL_FILE})."
        ),
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=None,
        help="Stop after emitting N events (default: stream indefinitely until Ctrl+C).",
    )
    parser.add_argument(
        "--anomaly-rate",
        type=float,
        default=float(os.getenv("PRODUCER_ANOMALY_RATE", str(DEFAULT_ANOMALY_RATE))),
        help=(
            "Fraction of events injected with quality anomalies "
            f"(default: {DEFAULT_ANOMALY_RATE})"
        ),
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Optional RNG seed for reproducible event generation.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint."""
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    generator = EcommerceEventGenerator(
        anomaly_rate=args.anomaly_rate,
        seed=args.seed,
    )

    if args.local_file is not None:
        logger.info(
            "Starting PulseLake producer in LOCAL JSONL mode -> %s (rate=%.1f/s, anomaly=%.1f%%)",
            args.local_file,
            args.rate,
            args.anomaly_rate * 100,
        )
        sink: EventSink = LocalJsonlSink(args.local_file)
    else:
        logger.info(
            "Starting PulseLake producer -> Kafka %s topic='%s' (rate=%.1f/s, anomaly=%.1f%%)",
            args.bootstrap_servers,
            args.topic,
            args.rate,
            args.anomaly_rate * 100,
        )
        try:
            sink = KafkaEventSink(
                bootstrap_servers=args.bootstrap_servers,
                topic=args.topic,
            )
        except Exception as exc:
            logger.error(
                "Could not connect to Kafka/Redpanda at %s (%s). "
                "Start infra with '.\\run.ps1 up' or pass '--local-file' for offline mode.",
                args.bootstrap_servers,
                exc,
            )
            return 1

    start = time.monotonic()
    stats = run_producer(
        sink=sink,
        generator=generator,
        rate=args.rate,
        max_events=args.max_events,
    )
    elapsed = max(time.monotonic() - start, 1e-6)
    logger.info(
        "Stopped. Emitted %d events in %.2fs (%.1f events/sec) | clean=%d | anomalies=%d (%s)",
        stats.total_emitted,
        elapsed,
        stats.total_emitted / elapsed,
        stats.clean_events,
        stats.anomalies_injected,
        dict(stats.anomaly_counts),
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
