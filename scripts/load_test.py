"""Load generator for PulseStream Layer 1: sends sample logs to POST /ingest."""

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
LEVELS = ["DEBUG", "INFO", "INFO", "INFO", "WARN", "ERROR"]


def build_log_event(seq: int) -> bytes:
    service = random.choice(SERVICES)
    level = random.choice(LEVELS)
    event = {
        "event_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service_name": service,
        "level": level,
        "latency_ms": round(random.uniform(1.2, 250.0), 2),
        "payload": {
            "seq": seq,
            "host": f"{service}-{random.randint(1, 4)}",
            "status_code": 500 if level == "ERROR" else 200,
            "message": f"Sample log event #{seq} from {service}",
        },
    }
    return json.dumps(event).encode("utf-8")


def send_one(url: str, seq: int) -> int:
    data = build_log_event(seq)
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


def run_load_test(url: str, rate: int, duration: int, workers: int) -> None:
    print(f"Starting load test: url={url} rate={rate} logs/sec duration={duration}s")
    total_accepted = 0
    total_failed = 0
    seq = 0
    start_all = time.perf_counter()

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for sec in range(duration):
            tick_start = time.perf_counter()
            futures = []
            for _ in range(rate):
                seq += 1
                futures.append(pool.submit(send_one, url, seq))

            sec_ok = 0
            sec_err = 0
            for fut in as_completed(futures):
                if fut.result() == 202:
                    sec_ok += 1
                else:
                    sec_err += 1

            total_accepted += sec_ok
            total_failed += sec_err
            elapsed = time.perf_counter() - tick_start
            print(
                f"[{sec + 1:02d}/{duration:02d}s] sent={rate} accepted={sec_ok} "
                f"failed={sec_err} batch_time={elapsed:.3f}s"
            )

            sleep_for = 1.0 - elapsed
            if sleep_for > 0:
                time.sleep(sleep_for)

    total_time = time.perf_counter() - start_all
    actual_rate = (total_accepted + total_failed) / total_time if total_time > 0 else 0
    print(
        f"\nDone in {total_time:.2f}s | accepted={total_accepted} | "
        f"failed={total_failed} | avg_rate={actual_rate:.1f} logs/sec"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="PulseStream 100 logs/sec load tester")
    parser.add_argument(
        "--url",
        default="http://localhost:8080/ingest",
        help="Target ingestion endpoint URL",
    )
    parser.add_argument(
        "--rate",
        type=int,
        default=100,
        help="Target logs per second (default: 100)",
    )
    parser.add_argument(
        "--duration",
        type=int,
        default=10,
        help="Test duration in seconds (default: 10)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=20,
        help="ThreadPoolExecutor worker count (default: 20)",
    )
    args = parser.parse_args()
    run_load_test(args.url, args.rate, args.duration, args.workers)


if __name__ == "__main__":
    main()
