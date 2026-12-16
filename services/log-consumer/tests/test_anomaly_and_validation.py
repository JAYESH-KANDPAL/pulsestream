from datetime import datetime, timezone
import json
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from anomaly_detector import AnomalyDetector, SlidingWindowTracker
from consumer import parse_and_validate


def test_parse_and_validate_valid_message():
    raw = json.dumps(
        {
            "event_id": "evt-100",
            "timestamp": "2026-12-16T07:00:00Z",
            "service_name": "auth-service",
            "level": "info",
            "latency_ms": 14.2,
            "payload": {"user": "u1"},
        }
    ).encode("utf-8")

    row, meta, err = parse_and_validate(raw)
    assert err is None
    assert row is not None
    assert meta is not None
    assert meta["event_id"] == "evt-100"
    assert meta["level"] == "INFO"
    assert meta["latency_ms"] == 14.2


def test_parse_and_validate_rejects_malformed_messages():
    assert parse_and_validate(b"\xff\xfe")[2] is not None
    assert parse_and_validate(b"{not-json")[2] is not None
    assert parse_and_validate(b'{"event_id":""}')[2] is not None

    bad_latency = json.dumps(
        {
            "event_id": "evt-101",
            "timestamp": "2026-12-16T07:00:00Z",
            "service_name": "auth-service",
            "level": "INFO",
            "latency_ms": -1,
            "payload": {"ok": True},
        }
    ).encode("utf-8")
    assert parse_and_validate(bad_latency)[2] is not None


def test_sliding_window_tracker_eviction_and_metrics():
    tracker = SlidingWindowTracker(window_seconds=60.0)

    m1 = tracker.record("payment-gateway", 10.0, "INFO", now=100.0)
    assert m1["request_volume"] == 1
    assert m1["error_rate"] == 0.0

    m2 = tracker.record("payment-gateway", 30.0, "ERROR", now=110.0)
    assert m2["request_volume"] == 2
    assert m2["avg_latency"] == 20.0
    assert m2["error_rate"] == 0.5

    # Advance past 60s from t=100.0 so the first entry is evicted
    m3 = tracker.record("payment-gateway", 50.0, "INFO", now=165.0)
    assert m3["request_volume"] == 2
    assert m3["avg_latency"] == 40.0
    assert m3["error_rate"] == 0.5


def test_anomaly_detector_flags_latency_and_error_spike():
    detector = AnomalyDetector(
        window_seconds=60.0,
        min_samples=50,
        contamination=0.02,
        retrain_interval=500,
    )
    now_dt = datetime.now(timezone.utc)

    baseline = [
        {
            "event_id": f"base-{i}",
            "timestamp": now_dt,
            "service_name": "payment-gateway",
            "level": "INFO",
            "latency_ms": 20.0 + (i % 5),
        }
        for i in range(60)
    ]
    assert detector.score_batch(baseline) == []

    spike_batch = [
        {
            "event_id": f"spike-{i}",
            "timestamp": now_dt,
            "service_name": "payment-gateway",
            "level": "ERROR",
            "latency_ms": 2500.0,
        }
        for i in range(5)
    ]
    anomalies = detector.score_batch(spike_batch)
    assert len(anomalies) > 0
    assert anomalies[0]["service_name"] == "payment-gateway"
    assert anomalies[0]["anomaly_score"] < 0
