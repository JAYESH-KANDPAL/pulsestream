import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
import logging
import os
from typing import Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
import psycopg2
from psycopg2.extras import RealDictCursor
import redis.asyncio as aioredis

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("pulsestream.ws_bridge")

REDIS_ADDR = os.getenv("REDIS_ADDR", "localhost:6379")
ANOMALY_CHANNEL = os.getenv("ANOMALY_REDIS_CHANNEL", "pulsestream:anomaly-alerts")
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgres://pulsestream:pulsestream@localhost:5432/pulsestream",
)


class ConnectionManager:
    def __init__(self) -> None:
        self.active: set[WebSocket] = set()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self.active.add(ws)
        logger.info("WebSocket client connected (total=%d)", len(self.active))

    def disconnect(self, ws: WebSocket) -> None:
        self.active.discard(ws)
        logger.info("WebSocket client disconnected (total=%d)", len(self.active))

    async def broadcast(self, message: dict[str, Any]) -> None:
        if not self.active:
            return
        payload = json.dumps(message)
        stale: list[WebSocket] = []
        for ws in list(self.active):
            try:
                await ws.send_text(payload)
            except Exception:
                stale.append(ws)
        for ws in stale:
            self.disconnect(ws)


manager = ConnectionManager()


def fetch_metrics_snapshot() -> dict[str, Any]:
    """Query TimescaleDB for recent throughput (logs/sec) and p95 latency."""
    try:
        conn = psycopg2.connect(DATABASE_URL, connect_timeout=3)
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT
                        COALESCE(COUNT(*), 0) AS total_last_60s,
                        COALESCE(
                            percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms),
                            0.0
                        ) AS p95_latency_ms,
                        COALESCE(AVG(latency_ms), 0.0) AS avg_latency_ms,
                        COALESCE(
                            SUM(CASE WHEN level IN ('ERROR', 'FATAL') THEN 1 ELSE 0 END),
                            0
                        ) AS error_count_60s
                    FROM logs
                    WHERE timestamp >= NOW() - INTERVAL '60 seconds';
                    """
                )
                summary = dict(cur.fetchone() or {})

                cur.execute(
                    """
                    SELECT
                        time_bucket('5 seconds', timestamp) AS bucket,
                        COUNT(*) / 5.0 AS throughput_rps,
                        COALESCE(
                            percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms),
                            0.0
                        ) AS p95_latency_ms
                    FROM logs
                    WHERE timestamp >= NOW() - INTERVAL '2 minutes'
                    GROUP BY bucket
                    ORDER BY bucket ASC;
                    """
                )
                series = [
                    {
                        "time": row["bucket"].isoformat(),
                        "throughput_rps": round(float(row["throughput_rps"]), 2),
                        "p95_latency_ms": round(float(row["p95_latency_ms"]), 2),
                    }
                    for row in cur.fetchall()
                ]

                cur.execute(
                    """
                    SELECT
                        event_id,
                        detected_at,
                        service_name,
                        anomaly_score,
                        latency_ms,
                        error_rate,
                        request_volume
                    FROM anomalies
                    ORDER BY detected_at DESC
                    LIMIT 15;
                    """
                )
                recent_anomalies = [
                    {
                        "event_id": r["event_id"],
                        "detected_at": r["detected_at"].isoformat(),
                        "service_name": r["service_name"],
                        "anomaly_score": round(float(r["anomaly_score"]), 4),
                        "latency_ms": round(float(r["latency_ms"]), 2),
                        "error_rate": round(float(r["error_rate"]), 4),
                        "request_volume": int(r["request_volume"]),
                    }
                    for r in cur.fetchall()
                ]

                total_60s = int(summary.get("total_last_60s", 0))
                return {
                    "type": "metrics",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "throughput_rps": round(total_60s / 60.0, 2),
                    "p95_latency_ms": round(float(summary.get("p95_latency_ms", 0.0)), 2),
                    "avg_latency_ms": round(float(summary.get("avg_latency_ms", 0.0)), 2),
                    "error_count_60s": int(summary.get("error_count_60s", 0)),
                    "series": series,
                    "recent_anomalies": recent_anomalies,
                }
        finally:
            conn.close()
    except Exception as exc:
        logger.warning("TimescaleDB snapshot error: %s", exc)
        return {
            "type": "metrics",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "throughput_rps": 0.0,
            "p95_latency_ms": 0.0,
            "avg_latency_ms": 0.0,
            "error_count_60s": 0,
            "series": [],
            "recent_anomalies": [],
        }


async def redis_pubsub_listener() -> None:
    host, _, port_str = REDIS_ADDR.partition(":")
    port = int(port_str) if port_str else 6379
    while True:
        try:
            client = aioredis.Redis(host=host, port=port, decode_responses=True)
            pubsub = client.pubsub()
            await pubsub.subscribe(ANOMALY_CHANNEL)
            logger.info("Subscribed to Redis Pub/Sub channel=%s", ANOMALY_CHANNEL)
            async for message in pubsub.listen():
                if message.get("type") != "message":
                    continue
                try:
                    alert = json.loads(message["data"])
                except Exception:
                    alert = {"raw": message["data"]}
                await manager.broadcast({"type": "anomaly_alert", "data": alert})
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Redis Pub/Sub listener error: %s (retrying in 2s)", exc)
            await asyncio.sleep(2.0)


async def metrics_broadcaster() -> None:
    while True:
        try:
            if manager.active:
                snapshot = await asyncio.to_thread(fetch_metrics_snapshot)
                await manager.broadcast(snapshot)
            await asyncio.sleep(2.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Metrics broadcaster error: %s", exc)
            await asyncio.sleep(2.0)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    pubsub_task = asyncio.create_task(redis_pubsub_listener())
    metrics_task = asyncio.create_task(metrics_broadcaster())
    try:
        yield
    finally:
        pubsub_task.cancel()
        metrics_task.cancel()
        await asyncio.gather(pubsub_task, metrics_task, return_exceptions=True)


app = FastAPI(title="PulseStream WebSocket Bridge", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/metrics")
async def get_metrics() -> dict[str, Any]:
    return await asyncio.to_thread(fetch_metrics_snapshot)


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket) -> None:
    await manager.connect(ws)
    try:
        initial = await asyncio.to_thread(fetch_metrics_snapshot)
        await ws.send_text(json.dumps(initial))
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(ws)
    except Exception:
        manager.disconnect(ws)
