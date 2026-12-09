import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "MarketPulse — Live Crypto Terminal",
  description: "Real-time Coinbase market analytics backed by Redis, Neon PostgreSQL, and FastAPI",
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en" className="dark">
      <body className="min-h-screen bg-terminal-bg text-slate-100 antialiased">
        {children}
      </body>
    </html>
  );
}

