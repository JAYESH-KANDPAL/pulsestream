"""Load generator for PulseStream: sends baseline traffic with periodic anomaly spikes."""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import json
import random
import time
import urllib.error
import urllib.request
import uuid

SERVICES = [
    "auth-service",
    "payment-gateway",
    "order-processor",
    "inventory-api",
    "notification-worker",
]
NORMAL_LEVELS = ["DEBUG", "INFO", "INFO", "INFO", "INFO", "WARN"]
ANOMALY_LEVELS = ["ERROR", "ERROR", "ERROR", "FATAL"]


def build_log_event(seq: int, anomalous: bool = False) -> bytes:
    if anomalous:
        service = "payment-gateway"
        level = random.choice(ANOMALY_LEVELS)
        latency_ms = round(random.uniform(900.0, 3500.0), 2)
        status_code = 503 if level == "FATAL" else 500
    else:
        service = random.choice(SERVICES)
        level = random.choice(NORMAL_LEVELS)
        latency_ms = round(random.uniform(5.0, 80.0), 2)
        status_code = 200

    event = {
        "event_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service_name": service,
        "level": level,
        "latency_ms": latency_ms,
        "payload": {
            "seq": seq,
            "host": f"{service}-{random.randint(1, 4)}",
            "status_code": status_code,
            "anomalous_injection": anomalous,
            "message": f"Sample log event #{seq} from {service}",
        },
    }
    return json.dumps(event).encode("utf-8")


def send_one(url: str, seq: int, anomalous: bool) -> int:
    data = build_log_event(seq, anomalous=anomalous)
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status
    except urllib.error.HTTPError as exc:
        return exc.code
    except Exception:
        return 0


def is_anomaly_second(sec: int, anomaly_every: int, anomaly_duration: int) -> bool:
    if anomaly_every <= 0 or sec < anomaly_every:
        return False
    return (sec % anomaly_every) < anomaly_duration


def run_load_test(
    url: str,
    rate: int,
    duration: int,
    workers: int,
    anomaly_every: int,
    anomaly_duration: int,
    anomaly_multiplier: int,
) -> None:
    print(
        f"Starting load test: url={url} base_rate={rate}/s duration={duration}s "
        f"anomaly_every={anomaly_every}s (duration={anomaly_duration}s, {anomaly_multiplier}x spike)"
    )
    total_accepted = 0
    total_rate_limited = 0
    total_failed = 0
    seq = 0
    start_all = time.perf_counter()

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for sec in range(duration):
            tick_start = time.perf_counter()
            anomalous = is_anomaly_second(sec, anomaly_every, anomaly_duration)
            batch_rate = rate * anomaly_multiplier if anomalous else rate

            futures = []
            for _ in range(batch_rate):
                seq += 1
                futures.append(pool.submit(send_one, url, seq, anomalous))

            sec_ok = 0
            sec_429 = 0
            sec_err = 0
            for fut in as_completed(futures):
                code = fut.result()
                if code == 202:
                    sec_ok += 1
                elif code == 429:
                    sec_429 += 1
                else:
                    sec_err += 1

            total_accepted += sec_ok
            total_rate_limited += sec_429
            total_failed += sec_err
            elapsed = time.perf_counter() - tick_start
            tag = " [ANOMALY SPIKE]" if anomalous else ""
            print(
                f"[{sec + 1:02d}/{duration:02d}s]{tag} sent={batch_rate} accepted={sec_ok} "
                f"rate_limited={sec_429} failed={sec_err} batch_time={elapsed:.3f}s"
            )

            sleep_for = 1.0 - elapsed
            if sleep_for > 0:
                time.sleep(sleep_for)

    total_time = time.perf_counter() - start_all
    total_sent = total_accepted + total_rate_limited + total_failed
    actual_rate = total_sent / total_time if total_time > 0 else 0
    print(
        f"\nDone in {total_time:.2f}s | accepted={total_accepted} | "
        f"rate_limited={total_rate_limited} | failed={total_failed} | avg_rate={actual_rate:.1f} logs/sec"
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="PulseStream load tester with periodic anomaly injection"
    )
    parser.add_argument(
        "--url",
        default="http://localhost:8080/ingest",
        help="Target ingestion endpoint URL",
    )
    parser.add_argument(
        "--rate",
        type=int,
        default=100,
        help="Baseline logs per second (default: 100)",
    )
    parser.add_argument(
        "--duration",
        type=int,
        default=45,
        help="Test duration in seconds (default: 45)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=40,
        help="ThreadPoolExecutor worker count (default: 40)",
    )
    parser.add_argument(
        "--anomaly-every",
        type=int,
        default=15,
        help="Inject an anomaly spike every N seconds (0 to disable, default: 15)",
    )
    parser.add_argument(
        "--anomaly-duration",
        type=int,
        default=3,
        help="Duration of each anomaly spike in seconds (default: 3)",
    )
    parser.add_argument(
        "--anomaly-multiplier",
        type=int,
        default=3,
        help="Traffic multiplier during anomaly spikes (default: 3)",
    )
    args = parser.parse_args()
    run_load_test(
        args.url,
        args.rate,
        args.duration,
        args.workers,
        args.anomaly_every,
        args.anomaly_duration,
        args.anomaly_multiplier,
    )


if __name__ == "__main__":
    main()
