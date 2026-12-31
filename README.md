# ⚡ PulseLake — Real-Time E-Commerce Lakehouse & AI Analytics Platform

![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5.5-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.3.2-003366?logo=databricks&logoColor=white)
![Redpanda](https://img.shields.io/badge/Redpanda-Kafka%20API-E94E31)
![DuckDB](https://img.shields.io/badge/DuckDB-Sub--10ms%20SQL-FFF000?logo=duckdb&logoColor=black)
![FastAPI](https://img.shields.io/badge/FastAPI-Serving%20Layer-009688?logo=fastapi&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-Dark%20Dashboard-FF4B4B?logo=streamlit&logoColor=white)
![CI](https://github.com/2400080269/PulseLake/actions/workflows/ci.yml/badge.svg)

**PulseLake** is a production-style, end-to-end **Real-Time E-Commerce Lakehouse & AI Analytics Platform**. Instead of a basic Kafka-to-console tutorial, PulseLake combines **Redpanda**, **PySpark Structured Streaming**, **Delta Lake Medallion architecture (Bronze → Silver + Quarantine → Gold)**, **DuckDB + FastAPI**, a **natural-language AI Insights Copilot**, and a **dark-mode Streamlit executive dashboard**.

---

## 🎯 Problem Statement

Modern e-commerce platforms lose revenue silently when **cart abandonment spikes**, **payment gateways degrade**, or **dirty upstream clickstream events** corrupt downstream KPIs. PulseLake solves both sides in real time:

1. **Streaming Reliability & Data Quality:** Captures high-velocity clickstream & order events into an immutable Bronze log, deduplicates late/duplicate events via **5-minute watermarking**, and automatically routes malformed records into a **Quarantine Delta table** with explicit `failure_reason` observability.
2. **Low-Latency Serving & AI Copilot:** Serves 1-minute windowed Gold KPIs via **DuckDB** (zero JVM overhead on reads) and empowers stakeholders to ask natural-language questions (*"Why did cart abandonment spike?"*) translated into safe read-only DuckDB SQL.

---

## 🏗️ Architecture

```mermaid
flowchart LR
    P["Python Event Producer\n(Funnel + ~5% Dirty Data)"] -->|"Kafka Topic:\necommerce_events"| RP["Redpanda Broker\n& Console (:8080)"]
    P -.->|"--local-file fallback"| JL["local_events.jsonl"]

    RP --> B["PySpark Bronze\n(Raw + Ingestion TS)"]
    JL --> B

    B -->|"Delta Append"| BD[("Delta: Bronze")]
    BD --> S["PySpark Silver\n(5m Watermark, Dedup,\nQuality Rules)"]

    S -->|"Clean Events"| SD[("Delta: Silver")]
    S -->|"Invalid Rows +\nfailure_reason"| QD[("Delta: Quarantine")]

    SD --> G["PySpark Gold\n(1-Min Tumbling Windows)"]
    G --> GD[("Delta: Gold Metrics")]

    GD --> DDB["DuckDB + FastAPI\n(:8000)"]
    QD --> DDB
    DDB <--> AI["AI Insights Copilot\n(Gemini / OpenRouter /\nRule-Based SQL Fallback)"]
    DDB --> UI["Streamlit Dark Dashboard\n(:8501)"]
```

---

## 🛡️ Data Quality & Quarantine Showcase

The event producer (`producer/event_generator.py`) intentionally injects **~5% realistic data quality anomalies** into the stream:

| Injected Anomaly | Silver Layer Detection | Action Taken |
| --- | --- | --- |
| Duplicate `event_id` | `withWatermark("event_ts", "5 minutes").dropDuplicates(["event_id"])` | Deduplicated automatically |
| Late-arriving timestamps (2–5 mins old) | 5-minute event-time watermark | Handled cleanly within window |
| Negative or `null` prices | `price IS NULL` / `price <= 0` | Quarantined (`null_price` / `non_positive_price`) |
| Invalid `event_type` | `event_type NOT IN VALID_EVENT_TYPES` | Quarantined (`invalid_event_type`) |
| Missing IDs / malformed JSON / bad qty | Schema & non-null checks | Quarantined (`missing_*_id` / `malformed_json`) |

All rejected records are persisted to `data/delta/quarantine` and surfaced live in the dashboard's **Data Quality & Quarantine** tab and `GET /api/quality/quarantine`.

---

## 🚀 Quickstart (Windows PowerShell + Docker)

### Prerequisites
- **Docker Desktop** (WSL2 backend recommended)
- **Python 3.11 or 3.12**

### 1. Install Python Dependencies
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
Copy-Item .env.example .env
```
*(Production API container builds use the slim, pinned `requirements.txt` + `Dockerfile`.)*

### 2. Start Redpanda + Optional Dockerized Spark
```powershell
# Start Redpanda broker + Redpanda Console (http://localhost:8080)
.\run.ps1 up
.\run.ps1 topics
.\run.ps1 health

# Start Linux Spark 3.5.5 container (avoids Windows winutils.exe / Java 21 issues)
.\run.ps1 spark-up
```

### 3. Run the Streaming Pipeline (4 Terminals)
```powershell
# Terminal 1: Start e-commerce clickstream producer (5 events/sec, 5% anomalies)
.\run.ps1 producer

# Terminal 2: Bronze ingestion (Kafka -> data/delta/bronze)
.\run.ps1 bronze

# Terminal 3: Silver transformation + Quarantine routing
.\run.ps1 silver

# Terminal 4: Gold 1-minute windowed aggregations
.\run.ps1 gold
```

### 4. Launch FastAPI & Executive Dashboard
```powershell
# Terminal 5: FastAPI + DuckDB serving layer (http://localhost:8000/docs)
.\run.ps1 api

# Terminal 6: Dark-mode Streamlit dashboard (http://localhost:8501)
.\run.ps1 dashboard
```

### Offline / No-Kafka Smoke Run
```powershell
.\run.ps1 producer -LocalFile -MaxEvents 200 -Rate 0
.\run.ps1 bronze -LocalSource -Once
.\run.ps1 silver -Once
.\run.ps1 gold -Once
```

---

## 🔌 API & AI Copilot Examples

| Method | Endpoint | Purpose |
| --- | --- | --- |
| `GET` | `/health` | Delta table readiness and Gold/Quarantine row counts |
| `GET` | `/api/metrics/overview` | Live revenue, orders/min, conversion rate, cart abandonment %, quarantined count |
| `GET` | `/api/metrics/categories?minutes=15` | Top categories by revenue + 1-minute trend time series |
| `GET` | `/api/quality/quarantine?limit=50` | Quarantined record count, breakdown by `failure_reason`, and recent rows |
| `POST` | `/api/ai/ask` | Natural-language question → safe read-only DuckDB SQL + insight |

### Example AI Copilot Request & Response
```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8000/api/ai/ask" `
  -ContentType "application/json" `
  -Body '{"question": "Why did cart abandonment spike?"}'
```

```json
{
  "question": "Why did cart abandonment spike?",
  "sql": "SELECT category, SUM(add_to_carts) AS add_to_carts, SUM(cart_abandonments) AS cart_abandonments, ... FROM gold_metrics GROUP BY category ORDER BY abandonment_rate_pct DESC LIMIT 15",
  "row_count": 6,
  "insight": "Highest cart abandonment is in 'Fashion' at 42.10% (24 abandoned carts). Across all categories, 89 carts were abandoned alongside 17 payment failures.",
  "provider_used": "rule_based_fallback",
  "execution_ms": 2.41
}
```
*(Set `GEMINI_API_KEY` or `OPENROUTER_API_KEY` in `.env` to switch from the deterministic rule-based fallback to live LLM SQL generation.)*

---

## 📊 Benchmarks

Run the automated benchmark suite locally after setting up your environment:
```powershell
.\run.ps1 benchmark
# Or without Spark:
python scripts/benchmark.py --skip-spark
```

| Benchmark Metric | Measured Result | Notes |
| --- | --- | --- |
| Producer In-Memory Throughput | `<fill-after-local-run> events/sec` | 10,000 events (`seed=42`) |
| Producer JSONL Sink Throughput | `<fill-after-local-run> events/sec` | Disk write throughput |
| Bronze → Silver → Gold Latency | `<fill-after-local-run> ms` | 1,000 events batch transform |
| `GET /api/metrics/overview` P50 / P95 | `<P50> ms / <P95> ms` | DuckDB + `deltalake` (100 runs) |
| `GET /api/metrics/categories` P50 / P95 | `<P50> ms / <P95> ms` | 15-min aggregation query |
| `POST /api/ai/ask` (Fallback) P50 / P95 | `<P50> ms / <P95> ms` | End-to-end Text-to-SQL + DuckDB |

---

## 🧪 Testing & CI

```powershell
.\run.ps1 lint   # ruff check .
.\run.ps1 test   # pytest
```

GitHub Actions (`.github/workflows/ci.yml`) runs `ruff check .` and the full `pytest` suite (including PySpark Medallion transformations, producer funnel & anomaly tests, and FastAPI/DuckDB tests) on every push and pull request.

---

## 📁 Project Structure

```text
PulseLake/
├── .github/workflows/ci.yml    # Ruff + Pytest CI pipeline (Python 3.11 + Java 17)
├── .streamlit/config.toml      # Dark-mode Streamlit theme
├── api/                        # FastAPI serving layer, DuckDB repo, AI Copilot
├── dashboard/                  # Streamlit + Plotly real-time executive UI
├── data/delta/                 # Gitignored Delta Lake storage (bronze/silver/quarantine/gold)
├── docs/                       # Architecture & networking notes
├── producer/                   # E-commerce funnel simulator + 5% anomaly injector
├── scripts/benchmark.py        # Throughput, pipeline latency & P50/P95 API benchmark
├── spark_jobs/                 # PySpark Structured Streaming Medallion jobs
├── tests/                      # Pytest suite (producer, transformations, API)
├── docker-compose.yml          # Redpanda, Redpanda Console (:8080), Spark 3.5.5 profile
├── run.ps1                     # Windows PowerShell orchestration CLI
└── Makefile                    # Linux/WSL2/macOS orchestration targets
```
