from prometheus_client import Counter, Gauge, Histogram

API_REQUESTS_TOTAL = Counter(
    "marketpulse_api_requests_total",
    "Total HTTP requests served by the FastAPI backend",
    ["method", "endpoint", "status_code"],
)

API_REQUEST_DURATION = Histogram(
    "marketpulse_api_request_duration_seconds",
    "HTTP request latency in seconds",
    ["method", "endpoint"],
    buckets=(0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5),
)

API_WS_CONNECTIONS = Gauge(
    "marketpulse_api_ws_connections_active",
    "Active frontend WebSocket connections per product",
    ["product_id"],
)

