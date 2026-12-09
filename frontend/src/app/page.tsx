"use client";

import { useCallback, useEffect, useState } from "react";
import LiveTables from "@/components/LiveTables";
import MarketChart from "@/components/MarketChart";
import TopNav from "@/components/TickerHeader";
import {
  WS_BASE_URL,
  fetchAnomalies,
  fetchCandles,
  fetchHealth,
  fetchProducts,
  fetchSnapshot,
  fetchTrades,
  fetchVwap,
} from "@/lib/api";
import type {
  AnomalyItem,
  CandleItem,
  HealthStatus,
  MarketSnapshot,
  TradeItem,
  VwapItem,
} from "@/types/market";

const DEFAULT_PRODUCTS = ["BTC-USD", "ETH-USD", "SOL-USD"];

export default function DashboardPage() {
  const [products, setProducts] = useState<string[]>(DEFAULT_PRODUCTS);
  const [selectedProduct, setSelectedProduct] = useState<string>("BTC-USD");
  const [snapshot, setSnapshot] = useState<MarketSnapshot | null>(null);
  const [watchlist, setWatchlist] = useState<Record<string, MarketSnapshot>>({});
  const [candles, setCandles] = useState<CandleItem[]>([]);
  const [vwap, setVwap] = useState<VwapItem[]>([]);
  const [trades, setTrades] = useState<TradeItem[]>([]);
  const [anomalies, setAnomalies] = useState<AnomalyItem[]>([]);
  const [health, setHealth] = useState<HealthStatus | null>(null);
  const [wsConnected, setWsConnected] = useState<boolean>(false);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    let retryTimer: ReturnType<typeof setTimeout> | null = null;

    const loadProducts = async () => {
      try {
        const list = await fetchProducts();
        if (active && list.length > 0) {
          setProducts(list);
          setSelectedProduct((curr) => (list.includes(curr) ? curr : list[0]));
        }
      } catch {
        if (active) {
          retryTimer = setTimeout(loadProducts, 5000);
        }
      }
    };

    loadProducts();
    return () => {
      active = false;
      if (retryTimer) clearTimeout(retryTimer);
    };
  }, []);

  const loadHistoricalData = useCallback(async (productId: string) => {
    try {
      const [c, v, t, a, h, s] = await Promise.all([
        fetchCandles(productId, 200),
        fetchVwap(productId, 100),
        fetchTrades(productId, 40),
        fetchAnomalies(undefined, 30),
        fetchHealth().catch(() => null),
        fetchSnapshot(productId).catch(() => null),
      ]);
      setCandles(c);
      setVwap(v);
      setTrades((prev) => (t.length > 0 ? t : prev));
      setAnomalies(a);
      if (h) setHealth(h);
      if (s) {
        setSnapshot(s);
        setWatchlist((prev) => ({ ...prev, [productId]: s }));
      }
      setErrorMsg(null);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Failed to reach FastAPI backend");
    }
  }, []);

  useEffect(() => {
    setTrades([]);
    loadHistoricalData(selectedProduct);
    const interval = setInterval(() => loadHistoricalData(selectedProduct), 30000);
    return () => clearInterval(interval);
  }, [selectedProduct, loadHistoricalData]);

  // Refresh watchlist prices for inactive pairs every 5s (active pair streams over WebSocket)
  useEffect(() => {
    let active = true;
    const otherProducts = products.filter((pid) => pid !== selectedProduct);
    if (otherProducts.length === 0) return;

    const pollWatchlist = async () => {
      const entries = await Promise.all(
        otherProducts.map(async (pid) => {
          try {
            const snap = await fetchSnapshot(pid);
            return [pid, snap] as const;
          } catch {
            return null;
          }
        })
      );
      if (!active) return;
      setWatchlist((prev) => {
        const next = { ...prev };
        for (const entry of entries) {
          if (entry) next[entry[0]] = entry[1];
        }
        return next;
      });
    };
    pollWatchlist();
    const timer = setInterval(pollWatchlist, 5000);
    return () => {
      active = false;
      clearInterval(timer);
    };
  }, [products, selectedProduct]);

  useEffect(() => {
    let ws: WebSocket | null = null;
    let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
    let stopped = false;
    let retryMs = 1000;

    const connect = () => {
      if (stopped) return;
      ws = new WebSocket(`${WS_BASE_URL}/ws/market/${encodeURIComponent(selectedProduct)}`);

      ws.onopen = () => {
        retryMs = 1000;
        setWsConnected(true);
      };

      ws.onmessage = (event) => {
        try {
          const data = JSON.parse(event.data) as MarketSnapshot;
          setSnapshot(data);
          setWatchlist((prev) => ({ ...prev, [data.product_id]: data }));

          const tick = data.latest_trade;
          if (tick?.trade_id && tick?.price && tick?.quantity && tick?.side && tick?.trade_time) {
            const liveTrade: TradeItem = {
              trade_id: tick.trade_id,
              product_id: tick.product_id || selectedProduct,
              price: Number(tick.price),
              quantity: Number(tick.quantity),
              side: tick.side,
              trade_time: tick.trade_time,
              exchange: tick.exchange || "COINBASE",
            };
            setTrades((prev) => {
              if (prev.some((t) => t.trade_id === liveTrade.trade_id && t.product_id === liveTrade.product_id)) {
                return prev;
              }
              return [liveTrade, ...prev].slice(0, 40);
            });
          }
        } catch {
          // Ignore malformed WS frame
        }
      };

      ws.onclose = () => {
        setWsConnected(false);
        if (!stopped) {
          const jitter = Math.floor(Math.random() * 500);
          reconnectTimer = setTimeout(connect, retryMs + jitter);
          retryMs = Math.min(retryMs * 2, 30000);
        }
      };

      ws.onerror = () => ws?.close();
    };

    connect();
    return () => {
      stopped = true;
      setWsConnected(false);
      if (reconnectTimer) clearTimeout(reconnectTimer);
      ws?.close();
    };
  }, [selectedProduct]);

  return (
    <main className="mx-auto max-w-[1440px] space-y-4 px-4 py-4 sm:px-6 lg:px-8">
      <TopNav
        products={products}
        selectedProduct={selectedProduct}
        onSelectProduct={setSelectedProduct}
        wsConnected={wsConnected}
        health={health}
      />

      {errorMsg && (
        <div className="rounded-lg border border-red-500/40 bg-red-500/10 px-4 py-2 text-xs text-red-300">
          Backend connection error: {errorMsg}. Verify FastAPI is running on {WS_BASE_URL.replace(/^ws/, "http")}.
        </div>
      )}

      <div className="grid grid-cols-1 gap-4 lg:grid-cols-12">
        <div className="lg:col-span-8 xl:col-span-9">
          <MarketChart
            productId={selectedProduct}
            candles={candles}
            vwap={vwap}
            trades={trades}
            snapshot={snapshot}
          />
        </div>
        <div className="lg:col-span-4 xl:col-span-3">
          <LiveTables
            products={products}
            selectedProduct={selectedProduct}
            onSelectProduct={setSelectedProduct}
            watchlist={watchlist}
            trades={trades}
            anomalies={anomalies}
          />
        </div>
      </div>
    </main>
  );
}
