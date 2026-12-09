# MarketPulse — Real-Time Crypto Streaming & Lakehouse Platform

[![Platform](https://img.shields.io/badge/Platform-Databricks%20%7C%20Confluent%20Cloud-blue?style=for-the-badge&logo=databricks)](https://databricks.com)
[![Stream Processing](https://img.shields.io/badge/Streaming-Flink%20%7C%20Spark%20Structured%20Streaming-orange?style=for-the-badge&logo=apachespark)](https://spark.apache.org)
[![Serving](https://img.shields.io/badge/Serving-FastAPI%20%7C%20Next.js%20%7C%20Redis%20%7C%20Neon-green?style=for-the-badge&logo=fastapi)](https://fastapi.tiangolo.com)
[![Serialization](https://img.shields.io/badge/Serialization-Apache%20Avro%20%7C%20Schema%20Registry-red?style=for-the-badge&logo=apachekafka)](https://avro.apache.org)

An end-to-end real-time cryptocurrency market data platform ingesting live trades from the **Coinbase Advanced Trade WebSocket**, serializing events with **Apache Avro** and **Confluent Schema Registry**, computing windowed aggregations via **Apache Flink SQL**, serving sub-second snapshots and charts through **Redis**, **Neon PostgreSQL**, **FastAPI**, and **Next.js**, propagating runtime operational configurations via **Debezium CDC**, and orchestrating a **Medallion Lakehouse** on **Databricks Lakeflow Declarative Pipelines (Unity Catalog)** with **Streamlit/Plotly** and **AI/BI Dashboards**.

---

## 1. System Architecture

```mermaid
flowchart TD
    CB["Coinbase Advanced Trade WS<br/>market_trades + heartbeats"] --> ING["Python Ingestion Engine<br/>(Decimal Validation + Avro + OTel)"]
    ING -->|Avro + W3C traceparent| T1["Kafka: trades.raw"]

    T1 --> FLK["Confluent Apache Flink SQL<br/>1m OHLCV · 5m VWAP · Whale Anomalies"]
    FLK --> T2["Kafka: candles.1m"]
    FLK --> T3["Kafka: vwap.5m"]
    FLK --> T4["Kafka: trades_anomalies_sink"]

    subgraph Serving ["Low-Latency Serving & Terminal"]
        T1 & T2 & T3 & T4 --> RC["Redis State Consumer<br/>(fastavro + Lua Timestamp Guard)"]
        T2 & T3 & T4 --> PC["Postgres Sink Consumer<br/>(Batched Idempotent Upserts)"]
        RC --> REDIS[("Redis Hashes")]
        PC --> NEON[("Neon PostgreSQL")]
        REDIS & NEON --> API["FastAPI Backend<br/>(REST + Shared WS Broadcast Hub)"]
        API --> UI["Next.js 15 Trading Terminal<br/>(Lightweight Charts + Live Rules)"]
    end

    subgraph CDC ["Operational CDC Plane"]
        UI --> API
        API --> PCDC[("postgres-cdc<br/>wal_level=logical")]
        PCDC --> DEB["Debezium Connect"]
        DEB --> TCDC["Kafka: cdc.marketpulse.*"]
        TCDC --> RC
    end

    subgraph Lakehouse ["Databricks Lakeflow Medallion"]
        T1 & T2 & T3 & T4 --> BRZ["Bronze Streaming Tables"]
        BRZ --> SLV["Silver Cleaned & Watermark-Deduped"]
        SLV --> GLD["Gold Materialized Views"]
        GLD --> DBAPP["Databricks Streamlit App & AI/BI SQL"]
    end
```

---

## 2. Medallion Architecture Breakdown (Databricks)

- **Bronze (`bronze.*`, isolated per DAB target via `marketpulse.bronze_schema`):** Raw Kafka micro-batches preserving `key`, `value`, `topic`, `partition`, `offset`, `timestamp`, `timestampType`, and `ingested_at`.
- **Silver (`silver.*`):** Strips the 5-byte Confluent wire header or queries Schema Registry (`avro_utils.py`), applies ANSI-safe `try_cast`/`try_to_timestamp`, enforces `@dp.expect_or_drop` constraints, and runs bounded 1-hour `dropDuplicatesWithinWatermark`.
- **Gold (`gold.*` Materialized Views):**
  - `market_metrics`: 1-hour OHLC (`min_by`/`max_by` ordered by `(trade_time, trade_id)`), turnover, VWAP, buyer/seller volume, and `buy_ratio`.
  - `price_analysis`: 1-minute volatility (`spread_bps`), % returns, and `BULLISH` / `BEARISH` / `DOJI` classification.
  - `volume_analysis`: USD-notional trade segmentation into **Retail** (`< $10,000`), **Mid-Tier** (`$10,000–$100,000`), and **Whale** (`>= $100,000`).
  - `vwap_analysis`: 5-minute VWAP vs. 1m candle close slippage (`slippage_bps`, `execution_regime`, momentum).
  - `anomaly_analysis`: Hourly whale anomaly frequencies and notional intensities.

---

## 3. Repository Structure

```text
marketpulse/
├── .env.example                          # Environment variables template
├── .github/workflows/                    # CI tests/builds, Databricks deploy, Terraform plan/apply
├── docker-compose.yml                    # Full local stack + optional `cdc` profile
├── Dockerfile                            # Python worker image (ingestion & stream consumers)
├── requirements.txt                      # Shared Python dependencies
├── schemas/                              # Apache Avro contracts (.avsc)
├── ingestion/                            # Coinbase WS client, parser, Decimal validator, Avro producer
├── flink/                                # Flink SQL DDL reference & 1m/5m/anomaly queries
├── processing/
│   ├── common/                           # FastAvroDecoder & OpenTelemetry trace propagation
│   ├── redis/                            # Coalesced Lua-guarded Redis state & CDC rule consumer
│   └── postgres/                         # Neon analytics sink, DDL, and CDC operational schema
├── cdc/                                  # Debezium PostgreSQL connector template & registration script
├── backend/                              # FastAPI REST + shared WebSocket broadcast hub + metrics
├── frontend/                             # Next.js 15 + TypeScript + Tailwind + lightweight-charts UI
├── monitoring/                           # Prometheus (+ alert.rules.yml), Grafana dashboard, Tempo
├── infra/terraform/                      # Confluent Cloud topics/SR + Databricks secret scope IaC
├── marketpulse_databricks/               # Databricks Asset Bundle (Lakeflow ETL + Streamlit App)
└── tests/                                # Python unit & API/consumer regression tests
```

---

## 4. Quickstart & Verification

### Prerequisites
- Python 3.11+ / 3.12, Node.js 20+, Docker & Docker Compose
- Confluent Cloud cluster + Schema Registry (optional Neon PostgreSQL & Databricks workspace)

### 1. Configure Environment
```bash
cp .env.example .env
# Populate Confluent Cloud, Schema Registry, and Neon credentials in .env
```

### 2. Run Automated Tests & Checks
```bash
# Root Python unit & regression tests
python -m unittest discover -s tests -v

# Databricks validator & pipeline config unit tests
python -m unittest marketpulse_databricks/tests/test_validator.py marketpulse_databricks/tests/test_pipeline_config.py -v

# Frontend typecheck & production build
cd frontend && npm ci && npm run lint && npm run build
```

### 3. Start Local Stack with Docker Compose
```bash
# Core streaming, Redis/Postgres sinks, FastAPI, Next.js, Prometheus, Grafana, Tempo
docker compose up -d

# Optional: enable Debezium CDC profile
# Set ENABLE_CDC_CONSUMER=true in .env, then:
docker compose --profile cdc up -d
python cdc/register_connector.py
```

### 4. Deploy Databricks Asset Bundle & Terraform
```bash
# Databricks Asset Bundle (dev isolates schemas as <user>_{bronze,silver,gold}; prod targets bronze/silver/gold)
cd marketpulse_databricks
databricks bundle deploy --target dev

# Terraform (configure remote state in infra/terraform/backend.hcl first)
cd ../infra/terraform
terraform init -backend-config=backend.hcl
terraform plan
```

---

## 5. Endpoints & Observability Ports (Bound to `127.0.0.1` by Default)

| Service | Default Address | Purpose |
|---|---|---|
| Next.js Terminal | `http://127.0.0.1:3001` | Live charts, trade tape, whale alerts & CDC rules UI |
| FastAPI Backend | `http://127.0.0.1:8080` | REST snapshots/history, WebSockets (`/ws/market/{id}`), `/health`, `/metrics` |
| Grafana | `http://127.0.0.1:3000` | Pipeline health, consumer lag, throughput & Tempo trace explorer |
| Prometheus | `http://127.0.0.1:9090` | Scrape metrics & `alert.rules.yml` evaluation |
| Tempo | `http://127.0.0.1:3200` | Distributed OpenTelemetry traces (OTLP gRPC on `4317`) |
| Debezium Connect (`cdc` profile) | `http://127.0.0.1:8083` | PostgreSQL logical replication connector API |

---

## 6. License

Distributed under the Apache 2.0 License.
