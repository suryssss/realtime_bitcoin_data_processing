"use client";

import { useState } from "react";
import { AlertTriangle } from "lucide-react";
import type { AnomalyItem, MarketSnapshot, TradeItem } from "@/types/market";

interface LiveTablesProps {
  products: string[];
  selectedProduct: string;
  onSelectProduct: (p: string) => void;
  watchlist: Record<string, MarketSnapshot>;
  trades: TradeItem[];
  anomalies: AnomalyItem[];
}

function fmtTime(iso: string): string {
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleTimeString("en-US", { hour12: false });
}

export default function LiveTables({
  products,
  selectedProduct,
  onSelectProduct,
  watchlist,
  trades,
  anomalies,
}: LiveTablesProps) {
  const [tab, setTab] = useState<"trades" | "anomalies">("trades");

  return (
    <aside className="flex flex-col gap-4">
      {/* Markets Watchlist Card */}
      <div className="rounded-xl border border-terminal-border bg-terminal-card p-4">
        <div className="mb-3 flex items-center justify-between">
          <h2 className="text-xs font-semibold uppercase tracking-wider text-slate-400">
            Markets Watchlist
          </h2>
          <span className="text-[11px] text-slate-500">Live Redis</span>
        </div>
        <div className="space-y-1.5">
          {products.map((pid) => {
            const snap = watchlist[pid];
            const price = snap?.latest_trade?.price ? Number(snap.latest_trade.price) : null;
            const side = snap?.latest_trade?.side;
            const active = pid === selectedProduct;
            return (
              <button
                key={pid}
                onClick={() => onSelectProduct(pid)}
                className={`flex w-full items-center justify-between rounded-lg border px-3 py-2 text-left text-xs transition ${
                  active
                    ? "border-emerald-500/40 bg-emerald-500/10"
                    : "border-transparent bg-terminal-bg/60 hover:border-terminal-border"
                }`}
              >
                <div>
                  <div className="font-semibold text-slate-100">{pid}</div>
                  <div className="text-[11px] text-slate-400">
                    {side ? `Last ${side}` : "Syncing"}
                  </div>
                </div>
                <div className="text-right font-mono">
                  <div className="font-semibold text-slate-100">
                    {price !== null ? `$${price.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}` : "—"}
                  </div>
                  {snap?.vwap_5m?.vwap && (
                    <div className="text-[10px] text-amber-400">
                      VWAP ${Number(snap.vwap_5m.vwap).toFixed(2)}
                    </div>
                  )}
                </div>
              </button>
            );
          })}
        </div>
      </div>

      {/* Tabbed Live Trade Tape & Whale Alerts */}
      <div className="flex-1 rounded-xl border border-terminal-border bg-terminal-card p-4">
        <div className="mb-3 flex items-center justify-between gap-2 border-b border-terminal-border pb-2.5">
          <div className="flex gap-1 text-xs">
            <button
              onClick={() => setTab("trades")}
              className={`rounded-md px-2.5 py-1 font-semibold transition ${
                tab === "trades" ? "bg-slate-800 text-slate-100" : "text-slate-400 hover:text-slate-200"
              }`}
            >
              Market Trades ({trades.length})
            </button>
            <button
              onClick={() => setTab("anomalies")}
              className={`inline-flex items-center gap-1 rounded-md px-2.5 py-1 font-semibold transition ${
                tab === "anomalies" ? "bg-purple-500/20 text-purple-300" : "text-slate-400 hover:text-slate-200"
              }`}
            >
              <AlertTriangle className="h-3 w-3" /> Whales ({anomalies.length})
            </button>
          </div>
        </div>

        <div className="max-h-[360px] overflow-y-auto">
          {tab === "trades" ? (
            trades.length === 0 ? (
              <p className="py-10 text-center text-xs text-slate-400">
                Waiting for live ticks...
              </p>
            ) : (
              <table className="w-full text-left text-xs">
                <thead className="sticky top-0 bg-terminal-card text-slate-400">
                  <tr className="border-b border-terminal-border">
                    <th className="py-1.5 pr-2">Price</th>
                    <th className="py-1.5 pr-2 text-right">Size</th>
                    <th className="py-1.5 text-right">Time</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-terminal-border/40 font-mono">
                  {trades.map((t) => (
                    <tr key={`${t.product_id}-${t.trade_id}`} className="hover:bg-slate-800/40">
                      <td
                        className={`py-1.5 pr-2 font-semibold ${
                          t.side === "BUY" ? "text-terminal-bull" : "text-terminal-bear"
                        }`}
                      >
                        ${t.price.toFixed(2)}
                      </td>
                      <td className="py-1.5 pr-2 text-right text-slate-300">
                        {t.quantity.toFixed(5)}
                      </td>
                      <td className="py-1.5 text-right text-slate-400">{fmtTime(t.trade_time)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )
          ) : anomalies.length === 0 ? (
            <p className="py-10 text-center text-xs text-slate-400">
              No whale anomalies (&gt;$100k) detected yet.
            </p>
          ) : (
            <table className="w-full text-left text-xs">
              <thead className="sticky top-0 bg-terminal-card text-slate-400">
                <tr className="border-b border-terminal-border">
                  <th className="py-1.5 pr-2">Pair</th>
                  <th className="py-1.5 pr-2 text-right">Notional</th>
                  <th className="py-1.5 text-right">Time</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-terminal-border/40 font-mono">
                {anomalies.map((a) => (
                  <tr key={`${a.product_id}-${a.trade_id}`} className="hover:bg-slate-800/40">
                    <td className="py-1.5 pr-2 font-semibold text-purple-300">{a.product_id}</td>
                    <td className="py-1.5 pr-2 text-right font-semibold text-amber-300">
                      ${a.trade_value.toLocaleString("en-US", { maximumFractionDigits: 0 })}
                    </td>
                    <td className="py-1.5 text-right text-slate-400">{fmtTime(a.trade_time)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      </div>
    </aside>
  );
}
