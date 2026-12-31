"""Unit tests for the PulseLake Phase 2 e-commerce event producer."""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from producer.event_generator import (
    DEFAULT_BOOTSTRAP_SERVERS,
    DEFAULT_LOCAL_FILE,
    DEFAULT_RATE,
    DEFAULT_TOPIC,
    EVENT_SCHEMA_FIELDS,
    VALID_EVENT_TYPES,
    EcommerceEventGenerator,
    KafkaEventSink,
    LocalJsonlSink,
    build_arg_parser,
    main,
    run_producer,
)

FIXED_NOW = datetime(2026, 12, 28, 12, 0, 0, tzinfo=UTC)


def _parse_utc_iso(ts: str) -> datetime:
    assert ts.endswith("Z")
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def test_clean_event_schema_and_types() -> None:
    generator = EcommerceEventGenerator(anomaly_rate=0.0, seed=42, clock=lambda: FIXED_NOW)
    events = [generator.next_event() for _ in range(100)]

    assert generator.stats.anomalies_injected == 0
    assert generator.stats.clean_events == 100

    for event in events:
        assert tuple(event.keys()) == EVENT_SCHEMA_FIELDS
        assert isinstance(event["event_id"], str) and event["event_id"]
        assert event["session_id"].startswith("sess_")
        assert event["user_id"].startswith("usr_")
        assert event["event_type"] in VALID_EVENT_TYPES
        assert event["product_id"].startswith("PROD-")
        assert isinstance(event["category"], str) and event["category"]
        assert isinstance(event["price"], float) and event["price"] > 0
        assert isinstance(event["quantity"], int) and event["quantity"] >= 1
        assert isinstance(event["country"], str) and len(event["country"]) == 2
        assert event["device"] in {"mobile", "desktop", "tablet"}
        assert _parse_utc_iso(event["event_timestamp"]) == FIXED_NOW


def test_funnel_state_transitions_and_session_consistency() -> None:
    generator = EcommerceEventGenerator(
        anomaly_rate=0.0,
        max_active_sessions=15,
        seed=123,
        clock=lambda: FIXED_NOW,
    )
    events_by_session: dict[str, list[dict]] = defaultdict(list)

    for _ in range(1500):
        ev = generator.next_event()
        events_by_session[ev["session_id"]].append(ev)

    allowed_transitions = {
        "page_view": {"page_view", "add_to_cart"},
        "add_to_cart": {"checkout", "cart_abandonment"},
        "checkout": {"purchase", "payment_failed", "cart_abandonment"},
        "purchase": set(),
        "cart_abandonment": set(),
        "payment_failed": set(),
    }

    observed_types: set[str] = set()
    for session_events in events_by_session.values():
        assert session_events[0]["event_type"] == "page_view"

        user_ids = {ev["user_id"] for ev in session_events}
        countries = {ev["country"] for ev in session_events}
        devices = {ev["device"] for ev in session_events}
        assert len(user_ids) == 1
        assert len(countries) == 1
        assert len(devices) == 1

        for idx, ev in enumerate(session_events):
            observed_types.add(ev["event_type"])
            if idx + 1 < len(session_events):
                nxt = session_events[idx + 1]["event_type"]
                assert nxt in allowed_transitions[ev["event_type"]], (
                    f"Invalid funnel transition: {ev['event_type']} -> {nxt}"
                )

    assert observed_types == set(VALID_EVENT_TYPES)


def test_anomaly_injection_rate_and_categories() -> None:
    # Default ~5% anomaly rate across 2,000 events
    gen_5pct = EcommerceEventGenerator(anomaly_rate=0.05, seed=7, clock=lambda: FIXED_NOW)
    for _ in range(2000):
        gen_5pct.next_event()

    ratio = gen_5pct.stats.anomalies_injected / gen_5pct.stats.total_emitted
    assert 0.03 <= ratio <= 0.07

    # Exercise all 5 anomaly subtypes explicitly
    gen_all = EcommerceEventGenerator(anomaly_rate=0.0, seed=99, clock=lambda: FIXED_NOW)
    # Seed clean event IDs first so duplicate_event_id can trigger
    seen_clean_ids = {gen_all.next_event()["event_id"] for _ in range(25)}

    gen_all.anomaly_rate = 1.0
    corrupted = [gen_all.next_event() for _ in range(200)]

    assert gen_all.stats.anomaly_counts["duplicate_event_id"] > 0
    assert gen_all.stats.anomaly_counts["negative_price"] > 0
    assert gen_all.stats.anomaly_counts["null_price"] > 0
    assert gen_all.stats.anomaly_counts["invalid_event_type"] > 0
    assert gen_all.stats.anomaly_counts["late_timestamp"] > 0

    assert any(ev["event_id"] in seen_clean_ids for ev in corrupted)
    assert any(ev["price"] is None for ev in corrupted)
    assert any(isinstance(ev["price"], (int, float)) and ev["price"] < 0 for ev in corrupted)
    assert any(ev["event_type"] not in VALID_EVENT_TYPES for ev in corrupted)

    late_deltas = [
        (FIXED_NOW - _parse_utc_iso(ev["event_timestamp"])).total_seconds()
        for ev in corrupted
    ]
    assert any(120 <= delta <= 300 for delta in late_deltas)


def test_local_jsonl_sink_and_run_producer(tmp_path: Path) -> None:
    out_file = tmp_path / "local_events.jsonl"
    sink = LocalJsonlSink(out_file)
    generator = EcommerceEventGenerator(anomaly_rate=0.05, seed=11, clock=lambda: FIXED_NOW)

    stats = run_producer(sink=sink, generator=generator, rate=0, max_events=40)

    assert stats.total_emitted == 40
    lines = out_file.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 40
    parsed = [json.loads(line) for line in lines]
    assert all(tuple(item.keys()) == EVENT_SCHEMA_FIELDS for item in parsed)


def test_kafka_event_sink_with_mock_producer() -> None:
    mock_producer = MagicMock()
    factory = MagicMock(return_value=mock_producer)

    sink = KafkaEventSink(
        bootstrap_servers="localhost:19092",
        topic="ecommerce_events",
        producer_factory=factory,
    )
    sample_event = {
        "event_id": "evt-1",
        "session_id": "sess_abc123",
        "event_type": "page_view",
    }

    sink.send(sample_event)
    sink.flush()
    sink.close()

    factory.assert_called_once()
    mock_producer.send.assert_called_once_with(
        "ecommerce_events",
        key="sess_abc123",
        value=sample_event,
    )
    mock_producer.flush.assert_called()
    mock_producer.close.assert_called_once()


def test_cli_arg_parser_defaults_and_local_flag() -> None:
    parser = build_arg_parser()

    defaults = parser.parse_args([])
    assert defaults.rate == DEFAULT_RATE
    assert defaults.bootstrap_servers == DEFAULT_BOOTSTRAP_SERVERS
    assert defaults.topic == DEFAULT_TOPIC
    assert defaults.local_file is None

    local_default = parser.parse_args(["--local-file"])
    assert local_default.local_file == str(DEFAULT_LOCAL_FILE)

    local_custom = parser.parse_args(["--local-file", "custom/events.jsonl", "--rate", "25"])
    assert local_custom.local_file == "custom/events.jsonl"
    assert local_custom.rate == 25.0


def test_generator_validation_guards() -> None:
    with pytest.raises(ValueError, match="anomaly_rate"):
        EcommerceEventGenerator(anomaly_rate=1.5)

    with pytest.raises(ValueError, match="max_active_sessions"):
        EcommerceEventGenerator(max_active_sessions=0)

    with pytest.raises(ValueError, match="bootstrap_servers"):
        KafkaEventSink(
            bootstrap_servers="  ",
            topic="ecommerce_events",
            producer_factory=MagicMock(),
        )


def test_main_local_file_cli(tmp_path: Path) -> None:
    out_file = tmp_path / "cli_events.jsonl"
    exit_code = main(
        [
            "--local-file",
            str(out_file),
            "--max-events",
            "15",
            "--rate",
            "0",
            "--seed",
            "5",
        ]
    )

    assert exit_code == 0
    lines = out_file.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 15
    assert all(tuple(json.loads(line).keys()) == EVENT_SCHEMA_FIELDS for line in lines)


def test_poison_pill_and_schema_drift_serialization(tmp_path: Path) -> None:
    out_file = tmp_path / "poison_events.jsonl"
    sink = LocalJsonlSink(out_file)
    gen = EcommerceEventGenerator(anomaly_rate=0.0, seed=10, clock=lambda: FIXED_NOW)

    valid_event = gen.next_event()
    poison_null_id = {**valid_event, "event_id": None}
    poison_negative_price = {**valid_event, "event_id": "evt-neg", "price": -42.5}
    poison_bad_ts = {**valid_event, "event_id": "evt-ts", "event_timestamp": "not-iso-ts"}
    poison_schema_drift = {
        **valid_event,
        "event_id": "evt-drift",
        "unexpected_nested": {"coupon": "BAD50"},
    }

    for payload in (
        valid_event,
        poison_null_id,
        poison_negative_price,
        poison_bad_ts,
        poison_schema_drift,
    ):
        sink.send(payload)
    sink.close()

    rows = [json.loads(line) for line in out_file.read_text(encoding="utf-8").splitlines()]
    assert len(rows) == 5
    assert rows[0]["event_id"] == valid_event["event_id"]
    assert rows[1]["event_id"] is None
    assert rows[2]["price"] == -42.5
    assert rows[3]["event_timestamp"] == "not-iso-ts"
    assert "unexpected_nested" in rows[4]
