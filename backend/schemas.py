from datetime import datetime
from typing import Any

from pydantic import BaseModel


class HealthResponse(BaseModel):
    status: str
    redis: str
    postgres: str


class ProductsResponse(BaseModel):
    products: list[str]


class MarketSnapshotResponse(BaseModel):
    product_id: str
    latest_trade: dict[str, Any] | None = None
    candle_1m: dict[str, Any] | None = None
    vwap_5m: dict[str, Any] | None = None
    latest_anomaly: dict[str, Any] | None = None


class CandleItem(BaseModel):
    product_id: str
    window_start: datetime
    window_end: datetime
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    volume: float
    trade_count: int


class VwapItem(BaseModel):
    product_id: str
    window_start: datetime
    window_end: datetime
    vwap: float
    total_volume: float
    trade_count: int


class AnomalyItem(BaseModel):
    trade_id: str
    product_id: str
    trade_time: datetime
    price: float
    quantity: float
    trade_value: float
    anomaly_type: str
    threshold: float


class TradeItem(BaseModel):
    trade_id: str
    product_id: str
    price: float
    quantity: float
    side: str
    trade_time: datetime
    exchange: str | None = None


class ProductConfigItem(BaseModel):
    product_id: str
    is_active: bool
    whale_threshold_usd: float
    updated_at: datetime


class ProductConfigUpdate(BaseModel):
    is_active: bool | None = None
    whale_threshold_usd: float | None = None


class AlertRuleItem(BaseModel):
    rule_id: int
    product_id: str
    condition_type: str
    threshold: float
    enabled: bool
    created_at: datetime


class AlertRuleCreate(BaseModel):
    product_id: str
    condition_type: str
    threshold: float
    enabled: bool = True

