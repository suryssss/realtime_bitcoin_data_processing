import asyncio
import logging
import os
import sys
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

if sys.platform == "win32" and not isinstance(
    asyncio.get_event_loop_policy(), asyncio.WindowsSelectorEventLoopPolicy
):
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

from backend.config import CORS_ORIGINS, get_admin_api_key  # noqa: E402
from backend.db import create_cdc_pool, create_pg_pool, create_redis_client  # noqa: E402
from backend.metrics import API_REQUEST_DURATION, API_REQUESTS_TOTAL  # noqa: E402
from backend.routes.config import router as config_router  # noqa: E402
from backend.routes.health import router as health_router  # noqa: E402
from backend.routes.market import router as market_router  # noqa: E402
from backend.routes.ws import MarketBroadcastHub, router as ws_router  # noqa: E402
from processing.common.tracing import init_tracing, shutdown_tracing  # noqa: E402

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("marketpulse-api")


@asynccontextmanager
async def lifespan(app: FastAPI):
    pg_pool = create_pg_pool()
    cdc_pool = create_cdc_pool()
    redis_client = create_redis_client()
    ws_hub = MarketBroadcastHub()
    await pg_pool.open(wait=False)
    await cdc_pool.open(wait=False)

    app.state.pg_pool = pg_pool
    app.state.cdc_pool = cdc_pool
    app.state.redis = redis_client
    app.state.ws_hub = ws_hub
    if not get_admin_api_key():
        logger.warning(
            "BACKEND_ADMIN_API_KEY is not set; mutating /api/v1/configs endpoints are unauthenticated."
        )
    logger.info("FastAPI backend initialized (Redis + Neon + CDC pool + WS hub ready)")

    try:
        yield
    finally:
        await ws_hub.close()
        await redis_client.aclose()
        await cdc_pool.close()
        await pg_pool.close()
        shutdown_tracing()
        logger.info("FastAPI backend resources closed")


def create_app() -> FastAPI:
    app = FastAPI(
        title="MarketPulse API",
        version="1.0.0",
        description="Real-time market serving API backed by Redis (hot state) and Neon PostgreSQL (history).",
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=CORS_ORIGINS,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.middleware("http")
    async def prometheus_middleware(request: Request, call_next):
        started = time.perf_counter()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            return response
        finally:
            route = request.scope.get("route")
            endpoint = getattr(route, "path", "__unmatched__")
            if endpoint != "/metrics":
                API_REQUESTS_TOTAL.labels(
                    method=request.method,
                    endpoint=endpoint,
                    status_code=str(status_code),
                ).inc()
                API_REQUEST_DURATION.labels(
                    method=request.method,
                    endpoint=endpoint,
                ).observe(time.perf_counter() - started)

    app.include_router(health_router)
    app.include_router(market_router)
    app.include_router(config_router)
    app.include_router(ws_router)

    init_tracing("marketpulse-backend")
    if os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "").strip():
        try:
            from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

            FastAPIInstrumentor.instrument_app(app)
        except Exception as exc:
            logger.warning("FastAPI OpenTelemetry instrumentation skipped: %s", exc)

    return app


app = create_app()

