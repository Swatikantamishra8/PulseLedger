# PulseLedger

**A Hybrid Real-Time Event Ingestion & Embedded OLAP Intelligence Engine**

PulseLedger combines a **Java 21 (Virtual Threads)** high-concurrency HTTP ingestion service with an **embedded DuckDB + dbt** analytical lakehouse—eliminating heavy message brokers (Kafka) and distributed compute clusters (Spark/Flink) for real-time telemetry, aggregations, and anomaly detection.

---

## Why Hybrid (Java 21 + DuckDB)?

| Concern | Traditional Stack | PulseLedger Hybrid Approach |
| --- | --- | --- |
| **Concurrent Ingestion** | Kafka + ZooKeeper/KRaft + Consumer Group | **Java 21 Virtual Threads** + lock-safe bounded ring buffer |
| **Storage & Transport** | Broker topics + ETL connector | Direct atomic writes to **Hive-partitioned NDJSON/Parquet** (`data/lake/dt=YYYY-MM-DD/`) |
| **OLAP & Aggregations** | Spark / Flink / External Warehouse | **Embedded DuckDB** zero-copy vectorized scans + **dbt-duckdb** |
| **Local Dev Footprint** | Multi-GB RAM cluster | Single `docker-compose up` or two lightweight local processes |

---

## Architecture

```mermaid
flowchart LR
    P["Event Producers / Load Simulator"] -->|"POST /api/v1/events (JSON)"| J["Java 21 Ingestor\n(Spring Boot 3 + Virtual Threads)"]
    J -->|"Enqueue"| B["Bounded Ring Buffer\n(Flush every N ms or M events)"]
    B -->|"Atomic Partitioned Write"| L[("Local Lakehouse\ndata/lake/dt=YYYY-MM-DD/*.json")]
    L -->|"Zero-copy read_json(hive_partitioning=true)"| D["Embedded DuckDB OLAP Engine\n+ dbt-duckdb Models"]
    D -->|"Hourly/Daily Marts & Z-Score > 2.5"| A["CLI Report & Streamlit Dashboard"]
    J -.->|"GET /health & /metrics"| A
```

---

## 1-Command Quickstart (`docker-compose`)

```bash
docker-compose up --build
```

Once running:
- **Ingestion API:** `http://localhost:8080/api/v1/events` (`GET /health`, `GET /metrics`)
- **Streamlit Analytics Dashboard:** `http://localhost:8501`
- **Fire synthetic burst traffic + anomaly spikes:**
  ```bash
  python scripts/simulate_events.py --total 1000 --concurrency 25 --anomaly-rate 0.05
  ```

---

## Local Development (Without Docker)

Using the included `Makefile`:

```bash
# Run Java & Python test suites
make test

# Terminal 1: Start Java 21 ingestion server on :8080
make run-ingestor

# Terminal 2: Fire synthetic events with anomaly spikes
make simulate

# Terminal 3: Run DuckDB + dbt models and inspect CLI analytics report
make dbt-run
make report

# Or launch the Streamlit UI
make dashboard
```

---

## Repository Layout

```text
├── ingestion-java/      # Java 21 + Spring Boot 3 virtual-thread event ingestor
├── analytics-olap/      # Embedded DuckDB engine, SQL queries, dbt project & pytest suite
├── dashboard/           # Streamlit interactive viewer & terminal CLI report
├── scripts/             # Concurrent load simulator with synthetic anomaly spikes
├── data/lake/           # Hive-partitioned NDJSON lakehouse (dt=YYYY-MM-DD/)
├── SPEC.md              # Buffering protocol, partitioning layout, and Z-score math
├── ROADMAP.md           # 10 tiered issues across [Track: Java] & [Track: Data Analytics]
└── CONTRIBUTING.md      # Independent setup guides for Java & Data tracks
```

---

## Benchmarks (Placeholders — Phase 1 Baseline)

> *Run `scripts/simulate_events.py` on your target hardware and update this table via PR.*

| Workload Profile | Concurrency | Batch Size (`M`) | Flush Interval (`N`) | Sustained Throughput (events/sec) | p99 Ingest Latency |
| --- | --- | --- | --- | --- | --- |
| Local Dev (4 vCPU) | 50 threads | 500 | 1000 ms | *TBD — benchmark pending* | *TBD* |
| Burst Stress (16 vCPU) | 500 virtual threads | 2000 | 500 ms | *TBD — benchmark pending* | *TBD* |
| DuckDB Cold Scan (1M rows) | Embedded (8 threads) | — | — | *TBD — query latency pending* | — |

---

## Contributing & Open Source

PulseLedger welcomes contributors for **KWoC**, **GSoC**, and independent open-source tracks!
See [CONTRIBUTING.md](CONTRIBUTING.md) for Java vs. Data Analytics setup and [ROADMAP.md](ROADMAP.md) for starter issues.

Licensed under the [MIT License](LICENSE).
