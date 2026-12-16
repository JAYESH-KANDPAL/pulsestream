from collections import defaultdict, deque
from datetime import datetime, timezone
import logging
import time
from typing import Any

import numpy as np
from sklearn.ensemble import IsolationForest

logger = logging.getLogger("pulsestream.anomaly")

ERROR_LEVELS = {"ERROR", "FATAL"}


class SlidingWindowTracker:
    """Maintains a 60-second in-memory sliding window of log metrics per service_name."""

    def __init__(self, window_seconds: float = 60.0) -> None:
        self.window_seconds = window_seconds
        self._windows: dict[str, deque[tuple[float, float, bool]]] = defaultdict(deque)

    def record(
        self,
        service_name: str,
        latency_ms: float,
        level: str,
        now: float | None = None,
    ) -> dict[str, float | int]:
        ts = now if now is not None else time.monotonic()
        is_error = level.upper() in ERROR_LEVELS

        dq = self._windows[service_name]
        dq.append((ts, latency_ms, is_error))

        cutoff = ts - self.window_seconds
        while dq and dq[0][0] < cutoff:
            dq.popleft()

        total = len(dq)
        avg_latency = sum(item[1] for item in dq) / total
        error_count = sum(1 for item in dq if item[2])
        error_rate = error_count / total

        return {
            "latency_ms": latency_ms,
            "avg_latency": avg_latency,
            "error_rate": error_rate,
            "request_volume": total,
        }


class AnomalyDetector:
    """Trains and runs a Scikit-learn Isolation Forest on 60s sliding-window features."""

    def __init__(
        self,
        window_seconds: float = 60.0,
        min_samples: int = 100,
        contamination: float = 0.02,
        retrain_interval: int = 250,
        max_history: int = 5000,
    ) -> None:
        self.tracker = SlidingWindowTracker(window_seconds=window_seconds)
        self.min_samples = min_samples
        self.contamination = contamination
        self.retrain_interval = retrain_interval
        self._history: deque[list[float]] = deque(maxlen=max_history)
        self._samples_since_fit = 0
        self._model: IsolationForest | None = None

    def _fit_model(self) -> None:
        x_train = np.array(self._history, dtype=np.float64)
        model = IsolationForest(
            n_estimators=100,
            contamination=self.contamination,
            random_state=42,
            n_jobs=-1,
        )
        model.fit(x_train)
        self._model = model
        self._samples_since_fit = 0
        logger.info(
            "Trained IsolationForest model on %d sliding-window samples (contamination=%.3f)",
            len(x_train),
            self.contamination,
        )

    def score_batch(self, events: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Update sliding windows and return detected anomaly records for the batch."""
        if not events:
            return []

        now = time.monotonic()
        feature_rows: list[list[float]] = []
        metrics_list: list[dict[str, float | int]] = []

        for ev in events:
            m = self.tracker.record(
                service_name=ev["service_name"],
                latency_ms=ev["latency_ms"],
                level=ev["level"],
                now=now,
            )
            metrics_list.append(m)
            feat = [
                float(m["latency_ms"]),
                float(m["avg_latency"]),
                float(m["error_rate"]),
                float(m["request_volume"]),
            ]
            feature_rows.append(feat)
            self._history.append(feat)
            self._samples_since_fit += 1

        if self._model is None:
            if len(self._history) >= self.min_samples:
                self._fit_model()
            return []

        x_batch = np.array(feature_rows, dtype=np.float64)
        preds = self._model.predict(x_batch)
        scores = self._model.decision_function(x_batch)

        anomalies: list[dict[str, Any]] = []
        detected_at = datetime.now(timezone.utc)

        for ev, m, pred, score in zip(events, metrics_list, preds, scores):
            if pred == -1:
                anomalies.append(
                    {
                        "event_id": ev["event_id"],
                        "detected_at": detected_at,
                        "service_name": ev["service_name"],
                        "anomaly_score": float(score),
                        "latency_ms": float(m["latency_ms"]),
                        "error_rate": float(m["error_rate"]),
                        "request_volume": int(m["request_volume"]),
                        "details": {
                            "level": ev["level"],
                            "window_avg_latency_ms": round(float(m["avg_latency"]), 2),
                            "window_error_rate": round(float(m["error_rate"]), 4),
                            "window_request_volume": int(m["request_volume"]),
                            "log_timestamp": ev["timestamp"].isoformat(),
                        },
                    }
                )

        if self._samples_since_fit >= self.retrain_interval:
            self._fit_model()

        return anomalies
