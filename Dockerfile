# ==============================================================================
# MarketPulse — Real-Time Ingestion & Redis Stream Processing Image
# ==============================================================================
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application artifacts
COPY schemas/ ./schemas/
COPY ingestion/ ./ingestion/
COPY processing/ ./processing/

# Run as non-privileged service user
RUN useradd -m -u 1000 appuser && chown -R appuser:appuser /app
USER appuser

# Default entrypoint runs WebSocket -> Kafka ingestion (overridable in compose)
CMD ["python", "-m", "ingestion.websocket_client"]
