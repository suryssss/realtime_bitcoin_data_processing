import type {
  AlertRuleCreate,
  AlertRuleItem,
  AnomalyItem,
  CandleItem,
  HealthStatus,
  MarketSnapshot,
  ProductConfigItem,
  TradeItem,
  VwapItem,
} from "@/types/market";

export const API_BASE_URL =
  process.env.NEXT_PUBLIC_API_URL || "http://localhost:8080";

export const WS_BASE_URL =
  process.env.NEXT_PUBLIC_WS_URL || API_BASE_URL.replace(/^http/, "ws");

export function priceDecimals(price: number | null | undefined): number {
  if (price === null || price === undefined || !Number.isFinite(price) || price === 0) {
    return 2;
  }
  const abs = Math.abs(price);
  if (abs >= 100) return 2;
  if (abs >= 1) return 4;
  return 6;
}

export function formatMoney(v: number | null | undefined, forcedDigits?: number): string {
  if (v === null || v === undefined || !Number.isFinite(v)) return "—";
  const digits = forcedDigits ?? priceDecimals(v);
  return new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    minimumFractionDigits: digits,
    maximumFractionDigits: digits,
  }).format(v);
}

async function fetchJson<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${API_BASE_URL}${path}`, {
    cache: "no-store",
    ...init,
  });
  if (!res.ok) {
    let detail = `API ${path} failed (${res.status})`;
    try {
      const body = (await res.json()) as { detail?: string };
      if (body?.detail) detail = body.detail;
    } catch {
      // ignore non-JSON error body
    }
    throw new Error(detail);
  }
  if (res.status === 204) {
    return undefined as T;
  }
  return (await res.json()) as T;
}

export async function fetchProducts(): Promise<string[]> {
  const data = await fetchJson<{ products: string[] }>("/api/v1/products");
  return data.products;
}

export async function fetchHealth(): Promise<HealthStatus> {
  const res = await fetch(`${API_BASE_URL}/health`, { cache: "no-store" });
  return (await res.json()) as HealthStatus;
}

export async function fetchSnapshot(productId: string): Promise<MarketSnapshot> {
  return fetchJson<MarketSnapshot>(`/api/v1/market/${encodeURIComponent(productId)}/snapshot`);
}

export async function fetchCandles(productId: string, limit = 200): Promise<CandleItem[]> {
  return fetchJson<CandleItem[]>(
    `/api/v1/market/${encodeURIComponent(productId)}/candles?limit=${limit}`
  );
}

export async function fetchVwap(productId: string, limit = 100): Promise<VwapItem[]> {
  return fetchJson<VwapItem[]>(
    `/api/v1/market/${encodeURIComponent(productId)}/vwap?limit=${limit}`
  );
}

export async function fetchTrades(productId: string, limit = 40): Promise<TradeItem[]> {
  return fetchJson<TradeItem[]>(
    `/api/v1/market/${encodeURIComponent(productId)}/trades?limit=${limit}`
  );
}

export async function fetchAnomalies(productId?: string, limit = 30): Promise<AnomalyItem[]> {
  const qs = productId
    ? `?product_id=${encodeURIComponent(productId)}&limit=${limit}`
    : `?limit=${limit}`;
  return fetchJson<AnomalyItem[]>(`/api/v1/anomalies${qs}`);
}

export async function fetchProductConfigs(): Promise<ProductConfigItem[]> {
  return fetchJson<ProductConfigItem[]>("/api/v1/configs/products");
}

export async function updateProductConfig(
  productId: string,
  payload: { is_active?: boolean; whale_threshold_usd?: number },
  apiKey?: string
): Promise<ProductConfigItem> {
  const headers: Record<string, string> = { "Content-Type": "application/json" };
  if (apiKey?.trim()) headers["X-API-Key"] = apiKey.trim();
  return fetchJson<ProductConfigItem>(
    `/api/v1/configs/products/${encodeURIComponent(productId)}`,
    {
      method: "PUT",
      headers,
      body: JSON.stringify(payload),
    }
  );
}

export async function fetchAlertRules(): Promise<AlertRuleItem[]> {
  return fetchJson<AlertRuleItem[]>("/api/v1/configs/alerts");
}

export async function createAlertRule(
  payload: AlertRuleCreate,
  apiKey?: string
): Promise<AlertRuleItem> {
  const headers: Record<string, string> = { "Content-Type": "application/json" };
  if (apiKey?.trim()) headers["X-API-Key"] = apiKey.trim();
  return fetchJson<AlertRuleItem>("/api/v1/configs/alerts", {
    method: "POST",
    headers,
    body: JSON.stringify(payload),
  });
}

export async function deleteAlertRule(ruleId: number, apiKey?: string): Promise<void> {
  const headers: Record<string, string> = {};
  if (apiKey?.trim()) headers["X-API-Key"] = apiKey.trim();
  return fetchJson<void>(`/api/v1/configs/alerts/${ruleId}`, {
    method: "DELETE",
    headers,
  });
}

