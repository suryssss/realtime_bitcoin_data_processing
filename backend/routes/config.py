from fastapi import APIRouter, HTTPException, Request

from backend.schemas import (
    AlertRuleCreate,
    AlertRuleItem,
    ProductConfigItem,
    ProductConfigUpdate,
)

router = APIRouter(prefix="/api/v1/configs", tags=["Operational CDC Configs"])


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
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"CDC config DB unavailable: {exc}") from exc


@router.put("/products/{product_id}", response_model=ProductConfigItem)
async def update_product_config(
    product_id: str,
    body: ProductConfigUpdate,
    request: Request,
) -> ProductConfigItem:
    """Update product config in postgres-cdc (emits Debezium CDC event when enabled)."""
    pid = product_id.strip().upper()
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
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"CDC config DB unavailable: {exc}") from exc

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
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"CDC config DB unavailable: {exc}") from exc


@router.post("/alerts", response_model=AlertRuleItem, status_code=201)
async def create_alert_rule(body: AlertRuleCreate, request: Request) -> AlertRuleItem:
    """Create a new alert rule in postgres-cdc (emits Debezium CDC event when enabled)."""
    pid = body.product_id.strip().upper()
    try:
        async with request.app.state.cdc_pool.connection() as conn:
            cur = await conn.execute(
                """
                INSERT INTO alert_rules (product_id, condition_type, threshold, enabled)
                VALUES (%s, %s, %s, %s)
                RETURNING rule_id, product_id, condition_type, threshold::float8, enabled, created_at
                """,
                (pid, body.condition_type.strip().upper(), body.threshold, body.enabled),
            )
            row = await cur.fetchone()
        return AlertRuleItem(**row)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"CDC config DB unavailable: {exc}") from exc

