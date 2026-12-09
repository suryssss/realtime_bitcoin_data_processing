# Establishing rules to only add valid records to Kafka.
"""
Validation rules:
    trade_id: non-empty string
    product_id: supported product
    price: positive finite number
    quantity: positive finite number
    side: exact 'BUY' or 'SELL'
    trade_time: valid ISO 8601 timestamp with timezone
"""

import os
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

VALID_SIDES = {"BUY", "SELL"}

_ENV_CACHE_KEY: tuple[str | None, str | None] | None = None
_ENV_CACHE_PRODUCTS: set[str] = set()


def get_supported_products() -> set[str]:
    """Load supported cryptocurrency pairs from environment or fallback to BTC-USD."""
    global _ENV_CACHE_KEY, _ENV_CACHE_PRODUCTS
    raw_products = os.getenv("PRODUCTS")
    raw_product_ids = os.getenv("PRODUCT_IDS")
    cache_key = (raw_products, raw_product_ids)

    if _ENV_CACHE_KEY == cache_key and _ENV_CACHE_PRODUCTS:
        return _ENV_CACHE_PRODUCTS

    env_products = raw_products or raw_product_ids or "BTC-USD"
    parsed = {p.strip().upper() for p in env_products.split(",") if p.strip()}
    _ENV_CACHE_KEY = cache_key
    _ENV_CACHE_PRODUCTS = parsed
    return parsed


VALID_PRODUCTS = get_supported_products()


def validate_trade(trade, allowed_products=None):
    """Validate a normalized trade event dictionary against schema and business rules."""
    if not isinstance(trade, dict):
        return False, ["Trade must be a dictionary"]

    errors = []
    supported_products = allowed_products if allowed_products is not None else get_supported_products()

    # 1. Validate trade_id
    trade_id = trade.get("trade_id")
    if not isinstance(trade_id, str) or not trade_id.strip():
        errors.append("Invalid trade_id")

    # 2. Validate product_id
    product_id = trade.get("product_id")
    if not isinstance(product_id, str) or product_id not in supported_products:
        errors.append(f"Unsupported product_id: {product_id}")

    # 3. Validate price
    try:
        price = Decimal(str(trade.get("price")))
        if not price.is_finite() or price <= 0:
            errors.append("Price must be finite and positive")
    except (InvalidOperation, TypeError, ValueError):
        errors.append("Invalid Price")

    # 4. Validate quantity
    try:
        quantity = Decimal(str(trade.get("quantity")))
        if not quantity.is_finite() or quantity <= 0:
            errors.append("Quantity must be finite and positive")
    except (InvalidOperation, TypeError, ValueError):
        errors.append("Invalid Quantity")

    # 5. Validate side (exact uppercase to match downstream Silver expectation)
    side = trade.get("side")
    if not isinstance(side, str) or side not in VALID_SIDES:
        errors.append("Unsupported side")

    # 6. Validate trade_time
    trade_time = trade.get("trade_time") or trade.get("time")
    try:
        if not isinstance(trade_time, str) or not trade_time.strip():
            raise ValueError("Timestamp must be a non-empty string")

        parsed_time = datetime.fromisoformat(
            trade_time.strip().replace("Z", "+00:00")
        )

        if parsed_time.tzinfo is None:
            raise ValueError("Timestamp must include timezone")

    except (ValueError, TypeError):
        errors.append("Invalid trade timestamp")

    if errors:
        return False, errors

    return True, []
