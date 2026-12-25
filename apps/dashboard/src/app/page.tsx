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
const FORCE_DEMO = process.env.NEXT_PUBLIC_DEMO_MODE === "true";

function resolveWsUrl(): string {
  if (ENV_WS_URL) return ENV_WS_URL;
  if (typeof window !== "undefined") {
    const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
    return `${proto}//${window.location.hostname}:8000/ws`;
  }
  return "ws://localhost:8000/ws";
}

function makeSimulatedPoint(spike: boolean): SeriesPoint {
  const throughput = spike
    ? 260 + Math.random() * 80
    : 92 + Math.random() * 20;
  const p95 = spike
    ? 1100 + Math.random() * 1400
    : 28 + Math.random() * 24;
  return {
    time: new Date().toISOString(),
    throughput_rps: Number(throughput.toFixed(1)),
    p95_latency_ms: Number(p95.toFixed(1)),
  };
}

export default function DashboardPage() {
  const [mode, setMode] = useState<"live" | "demo">(FORCE_DEMO ? "demo" : "live");
  const [connected, setConnected] = useState(false);
  const [throughput, setThroughput] = useState(102.4);
  const [p95Latency, setP95Latency] = useState(41.2);
  const [avgLatency, setAvgLatency] = useState(21.8);
  const [errors60s, setErrors60s] = useState(4);
  const [series, setSeries] = useState<SeriesPoint[]>([]);
  const [anomalies, setAnomalies] = useState<AnomalyRecord[]>([]);
  const [toasts, setToasts] = useState<ToastAlert[]>([]);
  const reconnectTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const demoTickRef = useRef(0);

  const pushAnomalyToast = useCallback((alert: AnomalyRecord) => {
    const toastId = `${alert.event_id}-${Date.now()}-${Math.random()}`;
    setToasts((prev) => [{ ...alert, toastId }, ...prev].slice(0, 4));
    setAnomalies((prev) => [alert, ...prev].slice(0, 15));
    setTimeout(() => {
      setToasts((prev) => prev.filter((t) => t.toastId !== toastId));
    }, 8000);
  }, []);

  const triggerDemoAnomaly = useCallback(() => {
    const alert: AnomalyRecord = {
      event_id: `sim-${Math.random().toString(36).slice(2, 8)}`,
      detected_at: new Date().toISOString(),
      service_name: "payment-gateway",
      anomaly_score: Number((-0.12 - Math.random() * 0.14).toFixed(4)),
      latency_ms: Number((1250 + Math.random() * 1600).toFixed(1)),
      error_rate: Number((0.45 + Math.random() * 0.35).toFixed(3)),
      request_volume: Math.floor(260 + Math.random() * 90),
    };
    const spikePoint = makeSimulatedPoint(true);
    setThroughput(spikePoint.throughput_rps);
    setP95Latency(spikePoint.p95_latency_ms);
    setAvgLatency(Number((spikePoint.p95_latency_ms * 0.62).toFixed(1)));
    setErrors60s((prev) => prev + Math.floor(15 + Math.random() * 25));
    setSeries((prev) => [...prev.slice(-23), spikePoint]);
    pushAnomalyToast(alert);
  }, [pushAnomalyToast]);

  // WebSocket connection (automatically falls back to Demo Mode if backend is unreachable)
  useEffect(() => {
    if (FORCE_DEMO) {
      setMode("demo");
      return;
    }

    let ws: WebSocket | null = null;
    let active = true;

    const connect = () => {
      if (!active) return;
      try {
        ws = new WebSocket(resolveWsUrl());
      } catch {
        setMode("demo");
        return;
      }

      ws.onopen = () => {
        if (!active) return;
        setConnected(true);
        setMode("live");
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
        setMode("demo");
        reconnectTimer.current = setTimeout(connect, 5000);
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
  }, [pushAnomalyToast]);

  // Client-side telemetry simulator when in Demo Mode
  useEffect(() => {
    if (mode !== "demo") return;

    const initial: SeriesPoint[] = Array.from({ length: 16 }, () =>
      makeSimulatedPoint(false)
    );
    setSeries(initial);

    const interval = setInterval(() => {
      demoTickRef.current += 1;
      const isSpike = demoTickRef.current % 8 === 0;
      if (isSpike) {
        triggerDemoAnomaly();
      } else {
        const pt = makeSimulatedPoint(false);
        setThroughput(pt.throughput_rps);
        setP95Latency(pt.p95_latency_ms);
        setAvgLatency(Number((pt.p95_latency_ms * 0.55).toFixed(1)));
        setErrors60s(Math.floor(2 + Math.random() * 6));
        setSeries((prev) => [...prev.slice(-23), pt]);
      }
    }, 1500);

    return () => clearInterval(interval);
  }, [mode, triggerDemoAnomaly]);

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
        <div className="flex items-center gap-3">
          {mode === "demo" && (
            <button
              onClick={triggerDemoAnomaly}
              className="rounded-lg border border-rose-500/50 bg-rose-500/15 px-3 py-1.5 text-xs font-medium text-rose-200 transition hover:bg-rose-500/25"
            >
              Inject Anomaly Spike
            </button>
          )}
          <div className="flex items-center gap-2 rounded-full border border-slate-800 bg-slate-900 px-3.5 py-1.5 text-xs font-medium">
            <span
              className={`h-2.5 w-2.5 rounded-full ${
                connected
                  ? "bg-emerald-400 animate-pulse"
                  : "bg-cyan-400 animate-pulse"
              }`}
            />
            <span className={connected ? "text-emerald-300" : "text-cyan-300"}>
              {connected ? "WebSocket Live" : "Interactive Demo Mode"}
            </span>
          </div>
        </div>
      </header>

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
                    No anomalies detected yet.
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
