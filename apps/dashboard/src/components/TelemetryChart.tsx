"use client";

import React from "react";

interface DataPoint {
  label: string;
  value: number;
}

interface TelemetryChartProps {
  title: string;
  unit: string;
  data: DataPoint[];
  strokeColor: string;
  fillColor: string;
}

export function TelemetryChart({
  title,
  unit,
  data,
  strokeColor,
  fillColor,
}: TelemetryChartProps) {
  const width = 560;
  const height = 180;
  const padX = 12;
  const padY = 16;

  const values = data.map((d) => d.value);
  const maxVal = Math.max(1, ...values);
  const latest = values.length > 0 ? values[values.length - 1] : 0;

  const points = data.map((d, idx) => {
    const x =
      data.length <= 1
        ? padX
        : padX + (idx / (data.length - 1)) * (width - padX * 2);
    const y =
      height - padY - (d.value / maxVal) * (height - padY * 2);
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  });

  const linePath = points.length > 0 ? `M ${points.join(" L ")}` : "";
  const areaPath =
    points.length > 1
      ? `${linePath} L ${(width - padX).toFixed(1)},${(height - padY).toFixed(1)} L ${padX.toFixed(1)},${(height - padY).toFixed(1)} Z`
      : "";

  return (
    <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-5 shadow-lg">
      <div className="mb-3 flex items-baseline justify-between">
        <h3 className="text-sm font-medium text-slate-300">{title}</h3>
        <span className="font-mono text-lg font-semibold text-white">
          {latest.toFixed(1)} <span className="text-xs text-slate-400">{unit}</span>
        </span>
      </div>

      {data.length === 0 ? (
        <div className="flex h-[180px] items-center justify-center text-xs text-slate-500">
          Waiting for telemetry stream...
        </div>
      ) : (
        <svg viewBox={`0 0 ${width} ${height}`} className="h-[180px] w-full overflow-visible">
          <line
            x1={padX}
            y1={height - padY}
            x2={width - padX}
            y2={height - padY}
            stroke="#1e293b"
            strokeWidth="1"
          />
          <line
            x1={padX}
            y1={padY}
            x2={width - padX}
            y2={padY}
            stroke="#1e293b"
            strokeDasharray="4 4"
            strokeWidth="1"
          />
          {areaPath && <path d={areaPath} fill={fillColor} />}
          {linePath && (
            <path
              d={linePath}
              fill="none"
              stroke={strokeColor}
              strokeWidth="2.5"
              strokeLinecap="round"
              strokeLinejoin="round"
            />
          )}
        </svg>
      )}
    </div>
  );
}
