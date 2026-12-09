from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from backend.config import get_supported_products
from backend.schemas import HealthResponse, ProductsResponse

router = APIRouter()


@router.get("/health", response_model=HealthResponse, tags=["System"])
async def health_check(request: Request) -> Response:
    """Verify Redis and Neon/PostgreSQL connectivity."""
    redis_status = "ok"
    postgres_status = "ok"

    try:
        await request.app.state.redis.ping()
    except Exception as exc:
        redis_status = f"error: {type(exc).__name__}"

    try:
        async with request.app.state.pg_pool.connection() as conn:
            await conn.execute("SELECT 1")
    except Exception as exc:
        postgres_status = f"error: {type(exc).__name__}"

    is_healthy = redis_status == "ok" and postgres_status == "ok"
    payload = HealthResponse(
        status="ok" if is_healthy else "degraded",
        redis=redis_status,
        postgres=postgres_status,
    )
    return JSONResponse(
        status_code=200 if is_healthy else 503,
        content=payload.model_dump(),
    )


@router.get("/metrics", tags=["System"])
async def prometheus_metrics() -> Response:
    """Expose Prometheus metrics for scraping."""
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@router.get("/api/v1/products", response_model=ProductsResponse, tags=["Market"])
async def list_products() -> ProductsResponse:
    """List supported trading pairs."""
    return ProductsResponse(products=get_supported_products())

