"use client";

import { Activity, Radio } from "lucide-react";
import type { HealthStatus } from "@/types/market";

interface TopNavProps {
  products: string[];
  selectedProduct: string;
  onSelectProduct: (product: string) => void;
  wsConnected: boolean;
  health: HealthStatus | null;
}

export default function TopNav({
  products,
  selectedProduct,
  onSelectProduct,
  wsConnected,
  health,
}: TopNavProps) {
  return (
    <nav className="flex flex-wrap items-center justify-between gap-4 border-b border-terminal-border pb-3">
      <div className="flex items-center gap-3">
        <div className="flex h-9 w-9 items-center justify-center rounded-lg bg-emerald-500/15 text-terminal-bull">
          <Activity className="h-5 w-5" />
        </div>
        <div>
          <span className="text-lg font-bold tracking-tight text-slate-100">
            MarketPulse
          </span>
          <span className="ml-2 rounded bg-slate-800 px-1.5 py-0.5 text-[10px] font-semibold uppercase tracking-wider text-slate-400">
            Pro Terminal
          </span>
        </div>
      </div>

      <div className="flex flex-wrap items-center gap-2.5">
        <div className="flex rounded-lg border border-terminal-border bg-terminal-card p-1">
          {products.map((product) => {
            const active = product === selectedProduct;
            return (
              <button
                key={product}
                onClick={() => onSelectProduct(product)}
                className={`rounded-md px-3 py-1 text-xs font-semibold transition ${
                  active
                    ? "bg-emerald-500/20 text-terminal-bull ring-1 ring-emerald-500/40"
                    : "text-slate-400 hover:text-slate-200"
                }`}
              >
                {product}
              </button>
            );
          })}
        </div>

        <div
          className={`flex items-center gap-1.5 rounded-full border px-3 py-1 text-xs font-medium ${
            wsConnected
              ? "border-emerald-500/30 bg-emerald-500/10 text-terminal-bull"
              : "border-amber-500/30 bg-amber-500/10 text-amber-400"
          }`}
        >
          <Radio className={`h-3 w-3 ${wsConnected ? "animate-pulse" : ""}`} />
          {wsConnected ? "LIVE" : "SYNCING"}
        </div>

        {health && (
          <div className="hidden items-center gap-2 rounded-full border border-terminal-border bg-terminal-card px-3 py-1 text-xs text-slate-400 md:flex">
            <span>
              Redis{" "}
              <strong className={health.redis === "ok" ? "text-terminal-bull" : "text-terminal-bear"}>
                ●
              </strong>
            </span>
            <span>
              Neon{" "}
              <strong className={health.postgres === "ok" ? "text-terminal-bull" : "text-terminal-bear"}>
                ●
              </strong>
            </span>
          </div>
        )}
      </div>
    </nav>
  );
}
