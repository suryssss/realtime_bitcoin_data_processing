"use client";

import { useEffect, useMemo, useRef, useState } from "react";
import {
  ColorType,
  CrosshairMode,
  createChart,
  type CandlestickData,
  type HistogramData,
  type IChartApi,
  type ISeriesApi,
  type LineData,
  type UTCTimestamp,
} from "lightweight-charts";
import { CandlestickChart, TrendingUp } from "lucide-react";
import { formatMoney, priceDecimals } from "@/lib/api";
import type { CandleItem, MarketSnapshot, TradeItem, VwapItem } from "@/types/market";

interface MarketChartProps {
  productId: string;
  candles: CandleItem[];
  vwap: VwapItem[];
  trades: TradeItem[];
  snapshot: MarketSnapshot | null;
}

type Timeframe = "LIVE" | "1m" | "5m" | "15m" | "1H";
type ChartStyle = "area" | "candles";

interface CrosshairReadout {
  open?: number;
  high?: number;
  low?: number;
  close?: number;
  value?: number;
  volume?: number;
  timeLabel?: string;
}

const PRODUCT_NAMES: Record<string, string> = {
  "BTC-USD": "Bitcoin",
  "ETH-USD": "Ethereum",
  "SOL-USD": "Solana",
};

const MAX_LIVE_POINTS = 3000;

function toUtcSec(ts: string): UTCTimestamp {
  return Math.floor(new Date(ts).getTime() / 1000) as UTCTimestamp;
}

function appendBoundedLivePoint(store: Map<number, number>, timeSec: number, price: number): void {
  store.set(timeSec, price);
  while (store.size > MAX_LIVE_POINTS) {
    const oldestKey = store.keys().next().value;
    if (oldestKey === undefined) break;
    store.delete(oldestKey);
  }
}

function resampleCandles(candles: CandleItem[], bucketMinutes: number): CandleItem[] {
  if (bucketMinutes <= 1) return candles;
  const bucketSec = bucketMinutes * 60;
  const grouped = new Map<number, CandleItem>();

  const sorted = [...candles].sort(
    (a, b) => new Date(a.window_start).getTime() - new Date(b.window_start).getTime()
  );

  for (const c of sorted) {
    const tSec = Math.floor(new Date(c.window_start).getTime() / 1000);
    const key = Math.floor(tSec / bucketSec) * bucketSec;
    const existing = grouped.get(key);
    if (!existing) {
      grouped.set(key, {
        ...c,
        window_start: new Date(key * 1000).toISOString(),
        window_end: new Date((key + bucketSec) * 1000).toISOString(),
      });
    } else {
      existing.high_price = Math.max(existing.high_price, c.high_price);
      existing.low_price = Math.min(existing.low_price, c.low_price);
      existing.close_price = c.close_price;
      existing.volume += c.volume;
      existing.trade_count += c.trade_count;
      existing.window_end = c.window_end;
    }
  }

  return Array.from(grouped.values());
}

function dedupeAndSortByTime<T extends { time: UTCTimestamp }>(items: T[]): T[] {
  const map = new Map<number, T>();
  for (const item of items) {
    if (Number.isFinite(item.time)) {
      map.set(item.time as number, item);
    }
  }
  return Array.from(map.entries())
    .sort((a, b) => a[0] - b[0])
    .map(([, val]) => val);
}

export default function MarketChart({
  productId,
  candles,
  vwap,
  trades,
  snapshot,
}: MarketChartProps) {
  const [timeframe, setTimeframe] = useState<Timeframe>("LIVE");
  const [chartStyle, setChartStyle] = useState<ChartStyle>("area");
  const [showVwap, setShowVwap] = useState<boolean>(true);
  const [hoverInfo, setHoverInfo] = useState<CrosshairReadout | null>(null);

  const containerRef = useRef<HTMLDivElement | null>(null);
  const chartRef = useRef<IChartApi | null>(null);
  const candleSeriesRef = useRef<ISeriesApi<"Candlestick"> | null>(null);
  const volumeSeriesRef = useRef<ISeriesApi<"Histogram"> | null>(null);
  const vwapSeriesRef = useRef<ISeriesApi<"Line"> | null>(null);
  const areaSeriesRef = useRef<ISeriesApi<"Area"> | null>(null);
  const livePointsRef = useRef<Map<number, number>>(new Map());
  const lastProductRef = useRef<string>(productId);
  const initialFitDoneRef = useRef<string>("");

  if (lastProductRef.current !== productId) {
    livePointsRef.current.clear();
    lastProductRef.current = productId;
  }

  useEffect(() => {
    setHoverInfo(null);
  }, [productId]);

  const resampledCandles = useMemo(() => {
    const mins =
      timeframe === "5m" ? 5 : timeframe === "15m" ? 15 : timeframe === "1H" ? 60 : 1;
    return resampleCandles(candles, mins);
  }, [candles, timeframe]);

  const livePrice = snapshot?.latest_trade?.price
    ? Number(snapshot.latest_trade.price)
    : trades[0]?.price ?? resampledCandles.at(-1)?.close_price ?? null;

  const basePrice =
    timeframe === "LIVE"
      ? (trades.at(-1)?.price ?? resampledCandles[0]?.open_price ?? livePrice)
      : (resampledCandles[0]?.open_price ?? livePrice);

  const priceDelta =
    livePrice !== null && basePrice !== null ? livePrice - basePrice : null;
  const priceDeltaPct =
    priceDelta !== null && basePrice && basePrice > 0
      ? (priceDelta / basePrice) * 100
      : null;
  const isPositive = priceDelta === null || priceDelta >= 0;

  const latestVwap = snapshot?.vwap_5m?.vwap
    ? Number(snapshot.vwap_5m.vwap)
    : vwap.at(-1)?.vwap ?? null;

  const effectiveStyle: ChartStyle = timeframe === "LIVE" ? "area" : chartStyle;
  const decimals = priceDecimals(livePrice);

  useEffect(() => {
    const container = containerRef.current;
    if (!container) return;

    const chart = createChart(container, {
      layout: {
        background: { type: ColorType.Solid, color: "#131722" },
        textColor: "#94a3b8",
        fontSize: 12,
      },
      grid: {
        vertLines: { color: "rgba(30, 41, 59, 0.55)" },
        horzLines: { color: "rgba(30, 41, 59, 0.55)" },
      },
      width: container.clientWidth,
      height: 480,
      timeScale: {
        timeVisible: true,
        secondsVisible: timeframe === "LIVE",
        borderColor: "#232936",
        rightOffset: 8,
      },
      rightPriceScale: {
        borderColor: "#232936",
        scaleMargins: { top: 0.12, bottom: effectiveStyle === "candles" ? 0.22 : 0.1 },
      },
      crosshair: {
        mode: CrosshairMode.Normal,
        vertLine: { color: "#475569", labelBackgroundColor: "#1e293b" },
        horzLine: { color: "#475569", labelBackgroundColor: "#1e293b" },
      },
    });

    if (effectiveStyle === "candles") {
      const candleSeries = chart.addCandlestickSeries({
        upColor: "#00c087",
        downColor: "#ff3b30",
        borderVisible: false,
        wickUpColor: "#00c087",
        wickDownColor: "#ff3b30",
      });
      const volumeSeries = chart.addHistogramSeries({
        priceFormat: { type: "volume" },
        priceScaleId: "",
      });
      volumeSeries.priceScale().applyOptions({
        scaleMargins: { top: 0.82, bottom: 0 },
      });
      candleSeriesRef.current = candleSeries;
      volumeSeriesRef.current = volumeSeries;
      areaSeriesRef.current = null;
    } else {
      const areaSeries = chart.addAreaSeries({
        lineColor: "#00c087",
        topColor: "rgba(0, 192, 135, 0.28)",
        bottomColor: "rgba(19, 23, 34, 0.0)",
        lineWidth: 2,
        crosshairMarkerRadius: 5,
        priceFormat: { type: "price", precision: 2, minMove: 0.01 },
      });
      areaSeriesRef.current = areaSeries;
      candleSeriesRef.current = null;
      volumeSeriesRef.current = null;
    }

    const vwapSeries = chart.addLineSeries({
      color: "#f59e0b",
      lineWidth: 2,
      lineStyle: 2,
      visible: showVwap,
      priceLineVisible: false,
      lastValueVisible: showVwap,
      title: "5m VWAP",
    });
    vwapSeriesRef.current = vwapSeries;
    chartRef.current = chart;
    initialFitDoneRef.current = "";

    chart.subscribeCrosshairMove((param) => {
      if (!param.time || !param.seriesData) {
        setHoverInfo(null);
        return;
      }
      const timeSec = typeof param.time === "number" ? param.time : null;
      const timeLabel = timeSec
        ? new Date(timeSec * 1000).toLocaleTimeString("en-US", { hour12: false })
        : undefined;

      if (effectiveStyle === "candles" && candleSeriesRef.current) {
        const bar = param.seriesData.get(candleSeriesRef.current) as CandlestickData | undefined;
        const vol = volumeSeriesRef.current
          ? (param.seriesData.get(volumeSeriesRef.current) as HistogramData | undefined)
          : undefined;
        if (bar) {
          setHoverInfo({
            open: bar.open,
            high: bar.high,
            low: bar.low,
            close: bar.close,
            volume: vol?.value,
            timeLabel,
          });
          return;
        }
      } else if (areaSeriesRef.current) {
        const pt = param.seriesData.get(areaSeriesRef.current) as LineData | undefined;
        if (pt) {
          setHoverInfo({ value: pt.value, timeLabel });
          return;
        }
      }
      setHoverInfo(null);
    });

    const observer = new ResizeObserver((entries) => {
      for (const entry of entries) {
        chart.applyOptions({ width: entry.contentRect.width });
      }
    });
    observer.observe(container);

    return () => {
      observer.disconnect();
      chart.remove();
      chartRef.current = null;
      candleSeriesRef.current = null;
      volumeSeriesRef.current = null;
      vwapSeriesRef.current = null;
      areaSeriesRef.current = null;
    };
    // Only recreate the chart instance when series type or time scale mode changes.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [effectiveStyle, timeframe]);

  useEffect(() => {
    if (!areaSeriesRef.current) return;
    areaSeriesRef.current.applyOptions({
      lineColor: isPositive ? "#00c087" : "#ff3b30",
      topColor: isPositive ? "rgba(0, 192, 135, 0.28)" : "rgba(255, 59, 48, 0.28)",
    });
  }, [isPositive, effectiveStyle]);

  useEffect(() => {
    const minMove = Number((10 ** -decimals).toFixed(decimals));
    const priceFormat = { type: "price" as const, precision: decimals, minMove };
    areaSeriesRef.current?.applyOptions({ priceFormat });
    candleSeriesRef.current?.applyOptions({ priceFormat });
    vwapSeriesRef.current?.applyOptions({ priceFormat });
  }, [decimals, effectiveStyle]);

  useEffect(() => {
    vwapSeriesRef.current?.applyOptions({
      visible: showVwap,
      lastValueVisible: showVwap,
    });
  }, [showVwap, effectiveStyle]);

  useEffect(() => {
    if (timeframe === "LIVE") {
      if (!areaSeriesRef.current || !vwapSeriesRef.current) return;

      for (const t of trades) {
        const sec = toUtcSec(t.trade_time) as number;
        if (Number.isFinite(sec) && Number.isFinite(t.price)) {
          appendBoundedLivePoint(livePointsRef.current, sec, t.price);
        }
      }
      for (const c of candles) {
        const sec = toUtcSec(c.window_end) as number;
        if (Number.isFinite(sec) && Number.isFinite(c.close_price) && !livePointsRef.current.has(sec)) {
          appendBoundedLivePoint(livePointsRef.current, sec, c.close_price);
        }
      }

      const linePoints = Array.from(livePointsRef.current.entries())
        .sort((a, b) => a[0] - b[0])
        .map(([time, value]) => ({ time: time as UTCTimestamp, value }));

      areaSeriesRef.current.setData(linePoints);
    } else if (effectiveStyle === "candles") {
      if (!candleSeriesRef.current || !volumeSeriesRef.current) return;
      const candlePoints: CandlestickData[] = dedupeAndSortByTime(
        resampledCandles.map((c) => ({
          time: toUtcSec(c.window_start),
          open: c.open_price,
          high: c.high_price,
          low: c.low_price,
          close: c.close_price,
        }))
      );
      const volumePoints: HistogramData[] = dedupeAndSortByTime(
        resampledCandles.map((c) => ({
          time: toUtcSec(c.window_start),
          value: c.volume,
          color: c.close_price >= c.open_price ? "rgba(0,192,135,0.35)" : "rgba(255,59,48,0.35)",
        }))
      );
      candleSeriesRef.current.setData(candlePoints);
      volumeSeriesRef.current.setData(volumePoints);
    } else {
      if (!areaSeriesRef.current) return;
      const linePoints: LineData[] = dedupeAndSortByTime(
        resampledCandles.map((c) => ({
          time: toUtcSec(c.window_start),
          value: c.close_price,
        }))
      );
      areaSeriesRef.current.setData(linePoints);
    }

    if (vwapSeriesRef.current) {
      const vwapPoints: LineData[] = dedupeAndSortByTime(
        vwap.map((v) => ({
          time: toUtcSec(v.window_end),
          value: v.vwap,
        }))
      );
      vwapSeriesRef.current.setData(vwapPoints);
    }

    const fitKey = `${productId}:${timeframe}:${effectiveStyle}`;
    if (initialFitDoneRef.current !== fitKey && (candles.length > 0 || trades.length > 0)) {
      chartRef.current?.timeScale().fitContent();
      initialFitDoneRef.current = fitKey;
    }
  }, [candles, resampledCandles, vwap, trades, productId, timeframe, effectiveStyle]);

  useEffect(() => {
    if (!snapshot) return;

    if (timeframe === "LIVE") {
      const tick = snapshot.latest_trade;
      if (tick?.price) {
        const price = Number(tick.price);
        const rawTime = tick.trade_time
          ? toUtcSec(tick.trade_time)
          : (Math.floor(Number(tick._event_timestamp || Date.now()) / 1000) as UTCTimestamp);
        if (Number.isFinite(price) && Number.isFinite(rawTime)) {
          appendBoundedLivePoint(livePointsRef.current, rawTime as number, price);
          try {
            areaSeriesRef.current?.update({ time: rawTime, value: price });
          } catch {
            const sorted = Array.from(livePointsRef.current.entries())
              .sort((a, b) => a[0] - b[0])
              .map(([time, value]) => ({ time: time as UTCTimestamp, value }));
            areaSeriesRef.current?.setData(sorted);
          }
        }
      }
    } else if (timeframe === "1m") {
      const c = snapshot.candle_1m;
      if (c?.window_start && c.open_price && c.high_price && c.low_price && c.close_price) {
        const time = toUtcSec(c.window_start);
        const open = Number(c.open_price);
        const high = Number(c.high_price);
        const low = Number(c.low_price);
        const close = Number(c.close_price);
        const volume = Number(c.volume || 0);
        if ([time, open, high, low, close].every(Number.isFinite)) {
          try {
            if (effectiveStyle === "candles") {
              candleSeriesRef.current?.update({ time, open, high, low, close });
              volumeSeriesRef.current?.update({
                time,
                value: volume,
                color: close >= open ? "rgba(0,192,135,0.35)" : "rgba(255,59,48,0.35)",
              });
            } else {
              areaSeriesRef.current?.update({ time, value: close });
            }
          } catch {
            // Ignore out-of-order candle update
          }
        }
      }
    }

    const v = snapshot.vwap_5m;
    if (v?.window_end && v.vwap) {
      const time = toUtcSec(v.window_end);
      const value = Number(v.vwap);
      if (Number.isFinite(time) && Number.isFinite(value)) {
        try {
          vwapSeriesRef.current?.update({ time, value });
        } catch {
          // Ignore out-of-order VWAP update
        }
      }
    }
  }, [snapshot, timeframe, effectiveStyle]);

  const hasChartData =
    timeframe === "LIVE"
      ? Boolean(snapshot?.latest_trade?.price) || trades.length > 0 || candles.length > 0
      : Boolean(snapshot?.candle_1m) || candles.length > 0;

  return (
    <section className="rounded-xl border border-terminal-border bg-terminal-card p-5">
      {/* Groww / TradingView Style Hero Price Header */}
      <div className="mb-4 flex flex-wrap items-start justify-between gap-4 border-b border-terminal-border pb-4">
        <div>
          <div className="flex items-center gap-2 text-xs font-medium text-slate-400">
            <span className="rounded bg-slate-800 px-2 py-0.5 text-slate-200">{productId}</span>
            <span>{PRODUCT_NAMES[productId] || productId}</span>
            <span>· Coinbase Spot</span>
          </div>
          <div className="mt-1.5 flex flex-wrap items-baseline gap-3">
            <span className="font-mono text-3xl font-bold tracking-tight text-slate-50">
              {formatMoney(livePrice)}
            </span>
            {priceDelta !== null && priceDeltaPct !== null && (
              <span
                className={`text-sm font-semibold ${
                  isPositive ? "text-terminal-bull" : "text-terminal-bear"
                }`}
              >
                {isPositive ? "▲ +" : "▼ "}
                {formatMoney(Math.abs(priceDelta), decimals)} ({isPositive ? "+" : ""}
                {priceDeltaPct.toFixed(2)}%)
              </span>
            )}
          </div>
          <div className="mt-1.5 flex flex-wrap items-center gap-4 text-xs text-slate-400">
            <span>
              5m VWAP: <strong className="font-mono text-amber-400">{formatMoney(latestVwap)}</strong>
            </span>
            {snapshot?.candle_1m && (
              <>
                <span>
                  1m H: <strong className="font-mono text-slate-200">{formatMoney(Number(snapshot.candle_1m.high_price))}</strong>
                </span>
                <span>
                  1m L: <strong className="font-mono text-slate-200">{formatMoney(Number(snapshot.candle_1m.low_price))}</strong>
                </span>
              </>
            )}
            {snapshot?.latest_trade?._age_ms !== undefined && (
              <span>Feed lag: {snapshot.latest_trade._age_ms}ms</span>
            )}
          </div>
        </div>

        {/* Timeframe + Style Controls */}
        <div className="flex flex-wrap items-center gap-2">
          <div className="flex rounded-lg border border-terminal-border bg-terminal-bg p-0.5 text-xs">
            {(["LIVE", "1m", "5m", "15m", "1H"] as Timeframe[]).map((tf) => (
              <button
                key={tf}
                onClick={() => setTimeframe(tf)}
                className={`rounded-md px-2.5 py-1 font-semibold transition ${
                  timeframe === tf
                    ? "bg-emerald-500/20 text-terminal-bull"
                    : "text-slate-400 hover:text-slate-200"
                }`}
              >
                {tf}
              </button>
            ))}
          </div>

          {timeframe !== "LIVE" && (
            <div className="flex rounded-lg border border-terminal-border bg-terminal-bg p-0.5 text-xs">
              <button
                onClick={() => setChartStyle("area")}
                title="Line / Area Chart"
                className={`inline-flex items-center gap-1 rounded-md px-2.5 py-1 font-medium transition ${
                  chartStyle === "area" ? "bg-slate-700 text-white" : "text-slate-400 hover:text-slate-200"
                }`}
              >
                <TrendingUp className="h-3.5 w-3.5" /> Line
              </button>
              <button
                onClick={() => setChartStyle("candles")}
                title="OHLCV Candlesticks"
                className={`inline-flex items-center gap-1 rounded-md px-2.5 py-1 font-medium transition ${
                  chartStyle === "candles" ? "bg-slate-700 text-white" : "text-slate-400 hover:text-slate-200"
                }`}
              >
                <CandlestickChart className="h-3.5 w-3.5" /> Candles
              </button>
            </div>
          )}

          <button
            onClick={() => setShowVwap((v) => !v)}
            className={`rounded-lg border px-2.5 py-1 text-xs font-medium transition ${
              showVwap
                ? "border-amber-500/40 bg-amber-500/10 text-amber-300"
                : "border-terminal-border text-slate-400 hover:text-slate-200"
            }`}
          >
            VWAP
          </button>
        </div>
      </div>

      {/* Crosshair Hover OHLC Legend */}
      <div className="mb-2 flex min-h-[20px] flex-wrap items-center gap-4 font-mono text-xs text-slate-400">
        {hoverInfo ? (
          hoverInfo.open !== undefined ? (
            <>
              <span className="text-slate-300">{hoverInfo.timeLabel}</span>
              <span>O <strong className="text-slate-100">{formatMoney(hoverInfo.open)}</strong></span>
              <span>H <strong className="text-terminal-bull">{formatMoney(hoverInfo.high)}</strong></span>
              <span>L <strong className="text-terminal-bear">{formatMoney(hoverInfo.low)}</strong></span>
              <span>C <strong className="text-slate-100">{formatMoney(hoverInfo.close)}</strong></span>
              {hoverInfo.volume !== undefined && (
                <span>Vol <strong className="text-slate-200">{hoverInfo.volume.toFixed(4)}</strong></span>
              )}
            </>
          ) : (
            <>
              <span className="text-slate-300">{hoverInfo.timeLabel}</span>
              <span>Price <strong className="text-slate-100">{formatMoney(hoverInfo.value)}</strong></span>
            </>
          )
        ) : (
          <span>Hover chart to inspect price · Scroll to zoom · Drag to pan</span>
        )}
      </div>

      {!hasChartData && (
        <div className="flex h-[480px] items-center justify-center rounded-lg border border-dashed border-terminal-border text-sm text-slate-400">
          {timeframe === "LIVE"
            ? `Waiting for live ${productId} ticks from WebSocket / Redis...`
            : `Awaiting 1-minute candle records in Neon PostgreSQL for ${productId}...`}
        </div>
      )}
      <div ref={containerRef} className={hasChartData ? "w-full" : "hidden"} />
    </section>
  );
}
