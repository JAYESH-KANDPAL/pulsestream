import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "PulseStream | Real-Time Log Telemetry & Anomaly Dashboard",
  description: "Live ingestion throughput, p95 latency, and ML anomaly detection",
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html lang="en">
      <body className="min-h-screen antialiased">{children}</body>
    </html>
  );
}
