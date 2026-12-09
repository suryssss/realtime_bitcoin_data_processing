"use client";

import { useCallback, useEffect, useState } from "react";
import { AlertTriangle, Bell, SlidersHorizontal, Trash2 } from "lucide-react";
import {
  createAlertRule,
  deleteAlertRule,
  fetchAlertRules,
  fetchProductConfigs,
  formatMoney,
  updateProductConfig,
} from "@/lib/api";
import type {
  AlertRuleItem,
  AnomalyItem,
  MarketSnapshot,
  ProductConfigItem,
  TradeItem,
} from "@/types/market";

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
  const [tab, setTab] = useState<"trades" | "anomalies" | "rules">("trades");
  const [configs, setConfigs] = useState<ProductConfigItem[]>([]);
  const [rules, setRules] = useState<AlertRuleItem[]>([]);
  const [adminKey, setAdminKey] = useState<string>("");
  const [thresholdInput, setThresholdInput] = useState<string>("100000");
  const [ruleCond, setRuleCond] = useState<"PRICE_ABOVE" | "PRICE_BELOW" | "TRADE_VALUE_ABOVE">("PRICE_ABOVE");
  const [ruleThreshold, setRuleThreshold] = useState<string>("");
  const [cfgStatus, setCfgStatus] = useState<string | null>(null);
  const [cfgBusy, setCfgBusy] = useState<boolean>(false);

  const loadCdcConfig = useCallback(async () => {
    try {
      const [cfgs, rls] = await Promise.all([fetchProductConfigs(), fetchAlertRules()]);
      setConfigs(cfgs);
      setRules(rls);
      const current = cfgs.find((c) => c.product_id === selectedProduct);
      if (current) {
        setThresholdInput(String(current.whale_threshold_usd));
      }
      setCfgStatus(null);
    } catch (err) {
      setCfgStatus(err instanceof Error ? err.message : "CDC config unavailable");
    }
  }, [selectedProduct]);

  useEffect(() => {
    if (tab === "rules") {
      loadCdcConfig();
    }
  }, [tab, loadCdcConfig]);

  const handleSaveThreshold = async () => {
    const val = Number(thresholdInput);
    if (!Number.isFinite(val) || val <= 0) {
      setCfgStatus("Whale threshold must be a positive number");
      return;
    }
    setCfgBusy(true);
    try {
      await updateProductConfig(selectedProduct, { whale_threshold_usd: val }, adminKey);
      setCfgStatus(`Updated ${selectedProduct} whale threshold to $${val.toLocaleString()}`);
      await loadCdcConfig();
    } catch (err) {
      setCfgStatus(err instanceof Error ? err.message : "Failed to update config");
    } finally {
      setCfgBusy(false);
    }
  };

  const handleCreateRule = async () => {
    const val = Number(ruleThreshold);
    if (!Number.isFinite(val) || val <= 0) {
      setCfgStatus("Rule threshold must be positive");
      return;
    }
    setCfgBusy(true);
    try {
      await createAlertRule(
        {
          product_id: selectedProduct,
          condition_type: ruleCond,
          threshold: val,
          enabled: true,
        },
        adminKey
      );
      setRuleThreshold("");
      setCfgStatus(`Added ${ruleCond} rule for ${selectedProduct}`);
      await loadCdcConfig();
    } catch (err) {
      setCfgStatus(err instanceof Error ? err.message : "Failed to create alert rule");
    } finally {
      setCfgBusy(false);
    }
  };

  const handleDeleteRule = async (ruleId: number) => {
    setCfgBusy(true);
    try {
      await deleteAlertRule(ruleId, adminKey);
      await loadCdcConfig();
    } catch (err) {
      setCfgStatus(err instanceof Error ? err.message : "Failed to delete rule");
    } finally {
      setCfgBusy(false);
    }
  };

  const activeConfig = configs.find((c) => c.product_id === selectedProduct);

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
                  <div className="font-semibold text-slate-100">{formatMoney(price)}</div>
                  {snap?.vwap_5m?.vwap && (
                    <div className="text-[10px] text-amber-400">
                      VWAP {formatMoney(Number(snap.vwap_5m.vwap))}
                    </div>
                  )}
                </div>
              </button>
            );
          })}
        </div>
      </div>

      {/* Tabbed Live Trade Tape, Whale Alerts & CDC Alert Rules */}
      <div className="flex-1 rounded-xl border border-terminal-border bg-terminal-card p-4">
        <div className="mb-3 flex items-center justify-between gap-2 border-b border-terminal-border pb-2.5">
          <div className="flex flex-wrap gap-1 text-xs">
            <button
              onClick={() => setTab("trades")}
              className={`rounded-md px-2.5 py-1 font-semibold transition ${
                tab === "trades" ? "bg-slate-800 text-slate-100" : "text-slate-400 hover:text-slate-200"
              }`}
            >
              Trades ({trades.length})
            </button>
            <button
              onClick={() => setTab("anomalies")}
              className={`inline-flex items-center gap-1 rounded-md px-2.5 py-1 font-semibold transition ${
                tab === "anomalies" ? "bg-purple-500/20 text-purple-300" : "text-slate-400 hover:text-slate-200"
              }`}
            >
              <AlertTriangle className="h-3 w-3" /> Whales ({anomalies.length})
            </button>
            <button
              onClick={() => setTab("rules")}
              className={`inline-flex items-center gap-1 rounded-md px-2.5 py-1 font-semibold transition ${
                tab === "rules" ? "bg-sky-500/20 text-sky-300" : "text-slate-400 hover:text-slate-200"
              }`}
            >
              <SlidersHorizontal className="h-3 w-3" /> Rules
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
                        {formatMoney(t.price)}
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
          ) : tab === "anomalies" ? (
            anomalies.length === 0 ? (
              <p className="py-10 text-center text-xs text-slate-400">
                No whale anomalies (&gt;=$100k) detected yet.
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
            )
          ) : (
            <div className="space-y-3 text-xs">
              <div>
                <label className="mb-1 block text-[11px] text-slate-400">
                  Admin API Key (optional unless configured)
                </label>
                <input
                  type="password"
                  value={adminKey}
                  onChange={(e) => setAdminKey(e.target.value)}
                  placeholder="X-API-Key"
                  className="w-full rounded border border-terminal-border bg-terminal-bg px-2.5 py-1.5 text-slate-100 outline-none focus:border-sky-500"
                />
              </div>

              <div className="rounded-lg border border-terminal-border bg-terminal-bg/60 p-2.5">
                <div className="mb-1.5 flex items-center justify-between">
                  <span className="font-semibold text-slate-200">{selectedProduct} Whale Threshold</span>
                  <span className="text-[11px] text-slate-400">
                    {activeConfig ? (activeConfig.is_active ? "Active" : "Paused") : "CDC"}
                  </span>
                </div>
                <div className="flex gap-1.5">
                  <input
                    type="number"
                    min="1"
                    step="1000"
                    value={thresholdInput}
                    onChange={(e) => setThresholdInput(e.target.value)}
                    className="w-full rounded border border-terminal-border bg-terminal-card px-2 py-1 font-mono text-slate-100 outline-none focus:border-emerald-500"
                  />
                  <button
                    onClick={handleSaveThreshold}
                    disabled={cfgBusy}
                    className="rounded bg-emerald-500/20 px-2.5 py-1 font-semibold text-terminal-bull hover:bg-emerald-500/30 disabled:opacity-50"
                  >
                    Save
                  </button>
                </div>
              </div>

              <div className="rounded-lg border border-terminal-border bg-terminal-bg/60 p-2.5">
                <div className="mb-1.5 flex items-center gap-1 font-semibold text-slate-200">
                  <Bell className="h-3.5 w-3.5 text-sky-400" /> Add Alert Rule ({selectedProduct})
                </div>
                <div className="flex gap-1.5">
                  <select
                    value={ruleCond}
                    onChange={(e) =>
                      setRuleCond(e.target.value as "PRICE_ABOVE" | "PRICE_BELOW" | "TRADE_VALUE_ABOVE")
                    }
                    className="rounded border border-terminal-border bg-terminal-card px-1.5 py-1 text-[11px] text-slate-200"
                  >
                    <option value="PRICE_ABOVE">PRICE &gt;=</option>
                    <option value="PRICE_BELOW">PRICE &lt;=</option>
                    <option value="TRADE_VALUE_ABOVE">VALUE &gt;=</option>
                  </select>
                  <input
                    type="number"
                    min="0"
                    step="any"
                    placeholder="Threshold"
                    value={ruleThreshold}
                    onChange={(e) => setRuleThreshold(e.target.value)}
                    className="w-full rounded border border-terminal-border bg-terminal-card px-2 py-1 font-mono text-slate-100 outline-none focus:border-sky-500"
                  />
                  <button
                    onClick={handleCreateRule}
                    disabled={cfgBusy}
                    className="rounded bg-sky-500/20 px-2.5 py-1 font-semibold text-sky-300 hover:bg-sky-500/30 disabled:opacity-50"
                  >
                    Add
                  </button>
                </div>
              </div>

              {cfgStatus && (
                <div className="rounded border border-slate-700 bg-slate-800/70 px-2.5 py-1.5 text-[11px] text-slate-300">
                  {cfgStatus}
                </div>
              )}

              <div className="space-y-1">
                {rules.length === 0 ? (
                  <p className="py-2 text-center text-[11px] text-slate-400">
                    No CDC alert rules configured yet.
                  </p>
                ) : (
                  rules.map((r) => (
                    <div
                      key={r.rule_id}
                      className="flex items-center justify-between rounded border border-terminal-border/60 bg-terminal-bg/40 px-2.5 py-1.5 font-mono text-[11px]"
                    >
                      <span>
                        <strong className="text-sky-300">{r.product_id}</strong> {r.condition_type}{" "}
                        {r.threshold.toLocaleString()}
                      </span>
                      <button
                        onClick={() => handleDeleteRule(r.rule_id)}
                        disabled={cfgBusy}
                        title="Delete rule"
                        className="text-slate-400 hover:text-terminal-bear"
                      >
                        <Trash2 className="h-3.5 w-3.5" />
                      </button>
                    </div>
                  ))
                )}
              </div>
            </div>
          )}
        </div>
      </div>
    </aside>
  );
}
