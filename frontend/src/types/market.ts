export interface RedisTradeHash {
  trade_id?: string;
  product_id?: string;
  price?: string;
  quantity?: string;
  side?: string;
  trade_time?: string;
  exchange?: string;
  _event_timestamp?: string;
  _event_seq?: string;
  _age_ms?: number;
}

export interface RedisCandleHash {
  product_id?: string;
  window_start?: string;
  window_end?: string;
  open_price?: string;
  high_price?: string;
  low_price?: string;
  close_price?: string;
  volume?: string;
  trade_count?: string;
  _event_timestamp?: string;
  _age_ms?: number;
}

export interface RedisVwapHash {
  product_id?: string;
  window_start?: string;
  window_end?: string;
  vwap?: string;
  total_volume?: string;
  trade_count?: string;
  _event_timestamp?: string;
  _age_ms?: number;
}

export interface RedisAnomalyHash {
  trade_id?: string;
  product_id?: string;
  trade_time?: string;
  price?: string;
  quantity?: string;
  trade_value?: string;
  anomaly_type?: string;
  threshold?: string;
  _event_timestamp?: string;
  _age_ms?: number;
}

export interface MarketSnapshot {
  product_id: string;
  latest_trade: RedisTradeHash | null;
  candle_1m: RedisCandleHash | null;
  vwap_5m: RedisVwapHash | null;
  latest_anomaly: RedisAnomalyHash | null;
}

export interface CandleItem {
  product_id: string;
  window_start: string;
  window_end: string;
  open_price: number;
  high_price: number;
  low_price: number;
  close_price: number;
  volume: number;
  trade_count: number;
}

export interface VwapItem {
  product_id: string;
  window_start: string;
  window_end: string;
  vwap: number;
  total_volume: number;
  trade_count: number;
}

export interface AnomalyItem {
  trade_id: string;
  product_id: string;
  trade_time: string;
  price: number;
  quantity: number;
  trade_value: number;
  anomaly_type: string;
  threshold: number;
}

export interface TradeItem {
  trade_id: string;
  product_id: string;
  price: number;
  quantity: number;
  side: string;
  trade_time: string;
  exchange: string | null;
}

export interface HealthStatus {
  status: string;
  redis: string;
  postgres: string;
}

export interface ProductConfigItem {
  product_id: string;
  is_active: boolean;
  whale_threshold_usd: number;
  updated_at: string;
}

export interface AlertRuleItem {
  rule_id: number;
  product_id: string;
  condition_type: "PRICE_ABOVE" | "PRICE_BELOW" | "TRADE_VALUE_ABOVE" | string;
  threshold: number;
  enabled: boolean;
  created_at: string;
}

export interface AlertRuleCreate {
  product_id: string;
  condition_type: "PRICE_ABOVE" | "PRICE_BELOW" | "TRADE_VALUE_ABOVE";
  threshold: number;
  enabled: boolean;
}

