import json
import logging
import secrets

from fastapi import APIRouter, Depends, Header, HTTPException, Request

from backend.config import get_admin_api_key
from backend.routes.market import validate_product
from backend.schemas import (
    AlertRuleCreate,
    AlertRuleItem,
    LiveCdcStateResponse,
    ProductConfigItem,
    ProductConfigUpdate,
)

router = APIRouter(prefix="/api/v1/configs", tags=["Operational CDC Configs"])
logger = logging.getLogger("marketpulse-api")


def require_admin_api_key(
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
) -> None:
    """Require X-API-Key header on mutating endpoints when BACKEND_ADMIN_API_KEY is configured."""
    expected = get_admin_api_key()
    if not expected:
        return
    if not x_api_key:
        raise HTTPException(status_code=401, detail="Missing X-API-Key header")
    if not secrets.compare_digest(x_api_key, expected):
        raise HTTPException(status_code=403, detail="Invalid X-API-Key")


@router.get("/products", response_model=list[ProductConfigItem])
async def list_product_configs(request: Request) -> list[ProductConfigItem]:
    """List operational product configurations stored in the CDC-tracked database."""
    try:
        async with request.app.state.cdc_pool.connection() as conn:
            cur = await conn.execute(
                """
                SELECT product_id, is_active, whale_threshold_usd::float8, updated_at
                FROM product_configs
                ORDER BY product_id ASC
                """
            )
            rows = await cur.fetchall()
        return [ProductConfigItem(**row) for row in rows]
    except Exception:
        logger.exception("Failed to list product configs from CDC Postgres")
        raise HTTPException(status_code=503, detail="CDC config database unavailable")


@router.put(
    "/products/{product_id}",
    response_model=ProductConfigItem,
    dependencies=[Depends(require_admin_api_key)],
)
async def update_product_config(
    product_id: str,
    body: ProductConfigUpdate,
    request: Request,
) -> ProductConfigItem:
    """Update product config in postgres-cdc (emits Debezium CDC event when enabled)."""
    pid = validate_product(product_id)
    try:
        async with request.app.state.cdc_pool.connection() as conn:
            cur = await conn.execute(
                """
                UPDATE product_configs
                SET is_active = COALESCE(%s, is_active),
                    whale_threshold_usd = COALESCE(%s, whale_threshold_usd),
                    updated_at = NOW()
                WHERE product_id = %s
                RETURNING product_id, is_active, whale_threshold_usd::float8, updated_at
                """,
                (body.is_active, body.whale_threshold_usd, pid),
            )
            row = await cur.fetchone()
    except Exception:
        logger.exception("Failed to update product config for %s", pid)
        raise HTTPException(status_code=503, detail="CDC config database unavailable")

    if not row:
        raise HTTPException(status_code=404, detail=f"Product config not found: {pid}")
    return ProductConfigItem(**row)


@router.get("/alerts", response_model=list[AlertRuleItem])
async def list_alert_rules(request: Request) -> list[AlertRuleItem]:
    """List configured alert rules in the CDC-tracked database."""
    try:
        async with request.app.state.cdc_pool.connection() as conn:
            cur = await conn.execute(
                """
                SELECT rule_id, product_id, condition_type, threshold::float8, enabled, created_at
                FROM alert_rules
                ORDER BY created_at DESC
                """
            )
            rows = await cur.fetchall()
        return [AlertRuleItem(**row) for row in rows]
    except Exception:
        logger.exception("Failed to list alert rules from CDC Postgres")
        raise HTTPException(status_code=503, detail="CDC config database unavailable")


@router.post(
    "/alerts",
    response_model=AlertRuleItem,
    status_code=201,
    dependencies=[Depends(require_admin_api_key)],
)
async def create_alert_rule(body: AlertRuleCreate, request: Request) -> AlertRuleItem:
    """Create a new alert rule in postgres-cdc (emits Debezium CDC event when enabled)."""
    pid = validate_product(body.product_id)
    try:
        async with request.app.state.cdc_pool.connection() as conn:
            cur = await conn.execute(
                """
                INSERT INTO alert_rules (product_id, condition_type, threshold, enabled)
                VALUES (%s, %s, %s, %s)
                RETURNING rule_id, product_id, condition_type, threshold::float8, enabled, created_at
                """,
                (pid, body.condition_type, body.threshold, body.enabled),
            )
            row = await cur.fetchone()
        return AlertRuleItem(**row)
    except Exception:
        logger.exception("Failed to create alert rule for %s", pid)
        raise HTTPException(status_code=503, detail="CDC config database unavailable")


@router.delete(
    "/alerts/{rule_id}",
    status_code=204,
    dependencies=[Depends(require_admin_api_key)],
)
async def delete_alert_rule(rule_id: int, request: Request) -> None:
    """Delete an alert rule from postgres-cdc (emits Debezium CDC delete tombstone)."""
    try:
        async with request.app.state.cdc_pool.connection() as conn:
            cur = await conn.execute(
                "DELETE FROM alert_rules WHERE rule_id = %s RETURNING rule_id",
                (rule_id,),
            )
            row = await cur.fetchone()
    except Exception:
        logger.exception("Failed to delete alert rule %s", rule_id)
        raise HTTPException(status_code=503, detail="CDC config database unavailable")

    if not row:
        raise HTTPException(status_code=404, detail=f"Alert rule not found: {rule_id}")


@router.get("/live/{product_id}", response_model=LiveCdcStateResponse)
async def get_live_cdc_state(product_id: str, request: Request) -> LiveCdcStateResponse:
    """Inspect CDC-propagated config, alert rules, and latest triggered alert in Redis."""
    pid = validate_product(product_id)
    try:
        pipe = request.app.state.redis.pipeline(transaction=False)
        pipe.hgetall(f"config:product:{pid}")
        pipe.hgetall(f"config:alerts:{pid}")
        pipe.hgetall(f"market:{pid}:alert:latest")
        prod_cfg, alerts_raw, latest_alert = await pipe.execute()
    except Exception:
        logger.exception("Failed to read live CDC state from Redis for %s", pid)
        raise HTTPException(status_code=503, detail="Redis serving cache unavailable")

    rules: list[dict] = []
    if alerts_raw and alerts_raw.get("rules_json"):
        try:
            rules = json.loads(alerts_raw["rules_json"])
        except json.JSONDecodeError:
            rules = []

    return LiveCdcStateResponse(
        product_id=pid,
        product_config=prod_cfg or None,
        alert_rules=rules,
        latest_alert=latest_alert or None,
    )

