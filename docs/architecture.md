# PulseLake Architecture & Phase 1 Infrastructure

## Repository Layout

- `producer/` — E-commerce clickstream & order event generator (Phase 2)
- `spark_jobs/` — PySpark Structured Streaming Medallion jobs: Bronze, Silver + Quarantine, Gold (Phase 3)
- `api/` — FastAPI + DuckDB analytics endpoints & AI Copilot (Phase 4)
- `dashboard/` — Streamlit + Plotly real-time executive dashboard (Phase 5)
- `tests/` — Pytest unit and data-quality test suite
- `data/delta/` — Local Delta Lake storage (gitignored except `.gitkeep`)
- `docs/` — Architecture notes and runbooks

## Local Networking Topology

| Component | Host Address | Docker Internal Address | Notes |
| --- | --- | --- | --- |
| Redpanda Kafka Broker | `localhost:19092` | `redpanda:9092` | Dual listeners prevent Docker DNS errors from host clients |
| Redpanda Console UI | `http://localhost:8080` | `http://redpanda-console:8080` | Inspect topics, partitions, messages, and consumer lag |
| Redpanda Schema Registry | `http://localhost:18081` | `redpanda:8081` | Optional schema registry endpoint |
| Redpanda HTTP Proxy | `http://localhost:18082` | `redpanda:8082` | Pandaproxy REST endpoint |
| Redpanda Admin API | `http://localhost:9644` | `redpanda:9644` | Cluster health and broker metrics |

## Why Spark Uses a Linux Docker Profile on Windows

Running PySpark + Delta Lake natively on Windows commonly fails due to missing `winutils.exe` / `hadoop.dll` binaries for local filesystem checkpointing and JVM module restrictions on newer JDKs (such as Java 21).

To avoid those issues, `docker-compose.yml` defines an optional `spark` profile (`apache/spark:3.5.5-java17-python3`) with persistent Ivy JAR caching (`spark-ivy-cache`) and mounted `./spark_jobs` and `./data` volumes:

- Phase 1 default (`docker compose up -d` / `.\run.ps1 up`) starts **only** Redpanda + Redpanda Console so local startup stays fast and lightweight.
- When running PySpark streaming jobs in Phase 3, start the Spark runner with `.\run.ps1 spark-up` (or `docker compose --profile spark up -d`).
