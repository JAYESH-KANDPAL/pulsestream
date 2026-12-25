"use client";

import React, { useCallback, useEffect, useRef, useState } from "react";
import { TelemetryChart } from "@/components/TelemetryChart";

interface SeriesPoint {
  time: string;
  throughput_rps: number;
  p95_latency_ms: number;
}

interface AnomalyRecord {
  event_id: string;
  detected_at: string;
  service_name: string;
  anomaly_score: number;
  latency_ms: number;
  error_rate: number;
  request_volume: number;
}

interface ToastAlert extends AnomalyRecord {
  toastId: string;
}

interface MetricsPayload {
  type: "metrics";
  timestamp: string;
  throughput_rps: number;
  p95_latency_ms: number;
  avg_latency_ms: number;
  error_count_60s: number;
  series: SeriesPoint[];
  recent_anomalies: AnomalyRecord[];
}

const ENV_WS_URL = process.env.NEXT_PUBLIC_WS_URL;

function resolveDefaultWsUrl(): string {
  if (ENV_WS_URL) return ENV_WS_URL;
  if (typeof window !== "undefined") {
    const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
    return `${proto}//${window.location.hostname}:8000/ws`;
  }
  return "ws://localhost:8000/ws";
}

export default function DashboardPage() {
  const [wsUrl, setWsUrl] = useState<string>("");
  const [wsInput, setWsInput] = useState<string>("");
  const [connected, setConnected] = useState(false);
  const [throughput, setThroughput] = useState(0);
  const [p95Latency, setP95Latency] = useState(0);
  const [avgLatency, setAvgLatency] = useState(0);
  const [errors60s, setErrors60s] = useState(0);
  const [series, setSeries] = useState<SeriesPoint[]>([]);
  const [anomalies, setAnomalies] = useState<AnomalyRecord[]>([]);
  const [toasts, setToasts] = useState<ToastAlert[]>([]);
  const reconnectTimer = useRef<ReturnType<typeof setTimeout> | null>(null);

  useEffect(() => {
    const resolved = resolveDefaultWsUrl();
    setWsUrl(resolved);
    setWsInput(resolved);
  }, []);

  const pushAnomalyToast = useCallback((alert: AnomalyRecord) => {
    const toastId = `${alert.event_id}-${Date.now()}`;
    setToasts((prev) => [{ ...alert, toastId }, ...prev].slice(0, 4));
    setAnomalies((prev) => [alert, ...prev].slice(0, 15));
    setTimeout(() => {
      setToasts((prev) => prev.filter((t) => t.toastId !== toastId));
    }, 8000);
  }, []);

  useEffect(() => {
    if (!wsUrl) return;
    let ws: WebSocket | null = null;
    let active = true;

    const connect = () => {
      if (!active) return;
      try {
        ws = new WebSocket(wsUrl);
      } catch {
        setConnected(false);
        return;
      }

      ws.onopen = () => {
        if (active) setConnected(true);
      };

      ws.onmessage = (event) => {
        try {
          const msg = JSON.parse(event.data);
          if (msg.type === "metrics") {
            const m = msg as MetricsPayload;
            setThroughput(m.throughput_rps);
            setP95Latency(m.p95_latency_ms);
            setAvgLatency(m.avg_latency_ms);
            setErrors60s(m.error_count_60s);
            setSeries(m.series || []);
            setAnomalies(m.recent_anomalies || []);
          } else if (msg.type === "anomaly_alert" && msg.data) {
            pushAnomalyToast(msg.data as AnomalyRecord);
          }
        } catch {
          // Ignore malformed frames
        }
      };

      ws.onclose = () => {
        if (!active) return;
        setConnected(false);
        reconnectTimer.current = setTimeout(connect, 2000);
      };

      ws.onerror = () => {
        ws?.close();
      };
    };

    connect();
    return () => {
      active = false;
      if (reconnectTimer.current) clearTimeout(reconnectTimer.current);
      ws?.close();
    };
  }, [wsUrl, pushAnomalyToast]);

  const handleConnectSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    if (wsInput.trim()) {
      setWsUrl(wsInput.trim());
    }
  };

  const throughputData = series.map((s) => ({
    label: s.time,
    value: s.throughput_rps,
  }));
  const latencyData = series.map((s) => ({
    label: s.time,
    value: s.p95_latency_ms,
  }));

  return (
    <main className="mx-auto max-w-7xl px-6 py-8">
      {/* Real-time Anomaly Alert Popups */}
      <div className="fixed right-5 top-5 z-50 flex w-96 flex-col gap-3">
        {toasts.map((toast) => (
          <div
            key={toast.toastId}
            className="rounded-lg border border-rose-500/60 bg-rose-950/95 p-4 shadow-2xl backdrop-blur"
          >
            <div className="flex items-start justify-between gap-2">
              <div>
                <p className="text-xs font-bold uppercase tracking-wider text-rose-300">
                  ML Anomaly Detected
                </p>
                <p className="mt-1 text-sm font-semibold text-white">
                  {toast.service_name}
                </p>
              </div>
              <button
                onClick={() =>
                  setToasts((prev) => prev.filter((t) => t.toastId !== toast.toastId))
                }
                className="text-xs text-rose-300 hover:text-white"
              >
                Dismiss
              </button>
            </div>
            <div className="mt-2 grid grid-cols-3 gap-2 font-mono text-xs text-rose-100">
              <span>Lat: {toast.latency_ms.toFixed(0)}ms</span>
              <span>Err: {(toast.error_rate * 100).toFixed(1)}%</span>
              <span>Score: {toast.anomaly_score.toFixed(3)}</span>
            </div>
          </div>
        ))}
      </div>

      {/* Header */}
      <header className="mb-8 flex flex-wrap items-center justify-between gap-4">
        <div>
          <h1 className="text-2xl font-bold tracking-tight text-white">
            PulseStream Telemetry
          </h1>
          <p className="text-sm text-slate-400">
            Distributed Log Ingestion, Rate Limiting &amp; Isolation Forest Anomaly Engine
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-3">
          <form onSubmit={handleConnectSubmit} className="flex items-center gap-2">
            <input
              type="text"
              value={wsInput}
              onChange={(e) => setWsInput(e.target.value)}
              placeholder="ws://localhost:8000/ws"
              className="w-56 rounded-lg border border-slate-800 bg-slate-900 px-3 py-1.5 font-mono text-xs text-slate-200 focus:border-cyan-500 focus:outline-none"
            />
            <button
              type="submit"
              className="rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700"
            >
              Connect
            </button>
          </form>

          <div className="flex items-center gap-2 rounded-full border border-slate-800 bg-slate-900 px-3.5 py-1.5 text-xs font-medium">
            <span
              className={`h-2.5 w-2.5 rounded-full ${
                connected ? "bg-emerald-400 animate-pulse" : "bg-rose-400"
              }`}
            />
            <span className={connected ? "text-emerald-300" : "text-rose-300"}>
              {connected ? "WebSocket Live" : "Backend Disconnected"}
            </span>
          </div>
        </div>
      </header>

      {!connected && (
        <div className="mb-6 rounded-xl border border-amber-500/40 bg-amber-950/30 px-4 py-3 text-xs text-amber-200">
          Waiting for real telemetry from <span className="font-mono">{wsUrl}</span>. Start the stack with{" "}
          <span className="font-mono">docker compose up --build</span> or connect to your hosted{" "}
          <span className="font-mono">ws-bridge</span> endpoint above.
        </div>
      )}

      {/* KPI Cards */}
      <section className="mb-8 grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
          <p className="text-xs uppercase tracking-wider text-slate-400">
            Ingestion Throughput
          </p>
          <p className="mt-2 font-mono text-3xl font-bold text-cyan-400">
            {throughput.toFixed(1)}
            <span className="ml-1.5 text-sm font-normal text-slate-400">logs/s</span>
          </p>
        </div>
        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
          <p className="text-xs uppercase tracking-wider text-slate-400">
            p95 Latency (60s)
          </p>
          <p className="mt-2 font-mono text-3xl font-bold text-violet-400">
            {p95Latency.toFixed(1)}
            <span className="ml-1.5 text-sm font-normal text-slate-400">ms</span>
          </p>
        </div>
        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
          <p className="text-xs uppercase tracking-wider text-slate-400">
            Avg Latency (60s)
          </p>
          <p className="mt-2 font-mono text-3xl font-bold text-emerald-400">
            {avgLatency.toFixed(1)}
            <span className="ml-1.5 text-sm font-normal text-slate-400">ms</span>
          </p>
        </div>
        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
          <p className="text-xs uppercase tracking-wider text-slate-400">
            Error Logs (60s)
          </p>
          <p className="mt-2 font-mono text-3xl font-bold text-rose-400">
            {errors60s}
          </p>
        </div>
      </section>

      {/* Live Charts */}
      <section className="mb-8 grid grid-cols-1 gap-6 lg:grid-cols-2">
        <TelemetryChart
          title="Ingestion Throughput (5s buckets)"
          unit="logs/s"
          data={throughputData}
          strokeColor="#22d3ee"
          fillColor="rgba(34, 211, 238, 0.14)"
        />
        <TelemetryChart
          title="p95 Latency (5s buckets)"
          unit="ms"
          data={latencyData}
          strokeColor="#a78bfa"
          fillColor="rgba(167, 139, 250, 0.14)"
        />
      </section>

      {/* Recent Anomalies Table */}
      <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
        <h2 className="mb-4 text-sm font-semibold uppercase tracking-wider text-slate-300">
          Recent ML Anomalies (TimescaleDB)
        </h2>
        <div className="overflow-x-auto">
          <table className="w-full text-left text-sm">
            <thead>
              <tr className="border-b border-slate-800 text-xs uppercase text-slate-400">
                <th className="py-2.5 pr-4">Detected At</th>
                <th className="py-2.5 pr-4">Service</th>
                <th className="py-2.5 pr-4">Latency</th>
                <th className="py-2.5 pr-4">Error Rate</th>
                <th className="py-2.5 pr-4">60s Volume</th>
                <th className="py-2.5">IF Score</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70 font-mono text-xs">
              {anomalies.length === 0 ? (
                <tr>
                  <td colSpan={6} className="py-6 text-center text-slate-500">
                    No anomalies recorded in TimescaleDB yet.
                  </td>
                </tr>
              ) : (
                anomalies.map((a) => (
                  <tr key={`${a.event_id}-${a.detected_at}`} className="hover:bg-slate-800/40">
                    <td className="py-2.5 pr-4 text-slate-300">
                      {new Date(a.detected_at).toLocaleTimeString()}
                    </td>
                    <td className="py-2.5 pr-4 font-semibold text-rose-300">
                      {a.service_name}
                    </td>
                    <td className="py-2.5 pr-4 text-amber-300">
                      {a.latency_ms.toFixed(1)} ms
                    </td>
                    <td className="py-2.5 pr-4 text-slate-200">
                      {(a.error_rate * 100).toFixed(1)}%
                    </td>
                    <td className="py-2.5 pr-4 text-slate-200">
                      {a.request_volume}
                    </td>
                    <td className="py-2.5 text-rose-400">
                      {a.anomaly_score.toFixed(4)}
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </section>
    </main>
  );
}
