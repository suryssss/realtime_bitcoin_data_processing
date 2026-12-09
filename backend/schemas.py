from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator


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
    whale_threshold_usd: float | None = Field(default=None, gt=0, allow_inf_nan=False)

    @model_validator(mode="after")
    def require_at_least_one_field(self) -> "ProductConfigUpdate":
        if self.is_active is None and self.whale_threshold_usd is None:
            raise ValueError("Provide at least one of 'is_active' or 'whale_threshold_usd'")
        return self


class AlertRuleItem(BaseModel):
    rule_id: int
    product_id: str
    condition_type: str
    threshold: float
    enabled: bool
    created_at: datetime


class AlertRuleCreate(BaseModel):
    product_id: str = Field(min_length=1, max_length=32)
    condition_type: Literal["PRICE_ABOVE", "PRICE_BELOW", "TRADE_VALUE_ABOVE"]
    threshold: float = Field(gt=0, allow_inf_nan=False)
    enabled: bool = True

    @field_validator("condition_type", mode="before")
    @classmethod
    def normalize_condition_type(cls, value: Any) -> Any:
        if isinstance(value, str):
            return value.strip().upper()
        return value


class LiveCdcStateResponse(BaseModel):
    product_id: str
    product_config: dict[str, Any] | None = None
    alert_rules: list[dict[str, Any]] = Field(default_factory=list)
    latest_alert: dict[str, Any] | None = None

