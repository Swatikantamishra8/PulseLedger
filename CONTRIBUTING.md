# Contributing to PulseLedger

Welcome! PulseLedger is designed for **two parallel contributor tracks**—Java Systems Engineering and Python/DuckDB/dbt Data Analytics—connected cleanly by the `data/lake/dt=YYYY-MM-DD/` lakehouse schema. You can develop and test either track independently.

---

## Prerequisites

- **Git**
- **Track 1 (Java):** JDK 21+ and Maven 3.9+ (or use `./mvnw` / `mvnw.cmd` in `ingestion-java/`)
- **Track 2 (Data Analytics):** Python 3.11+
- **Full Stack (Optional):** Docker & Docker Compose

---

## Track 1: Java 21 Ingestion Contributors (`ingestion-java/`)

1. Navigate to the Java module:
   ```bash
   cd ingestion-java
   ```
2. Run JUnit 5 tests:
   ```bash
   mvn test
   ```
3. Run the ingestion server locally (writes to `../data/lake`):
   ```bash
   mvn spring-boot:run
   ```
4. Verify endpoints:
   ```bash
   curl http://localhost:8080/health
   curl http://localhost:8080/metrics
   ```

**Java Guidelines:**
- Target **Java 21** language features and Virtual Threads (`Executors.newVirtualThreadPerTaskExecutor()`).
- Keep the bounded buffer lock-safe and non-blocking on disk I/O inside the HTTP request path.
- Every PR modifying `ingestion-java/` must pass `mvn test` and preserve the JSON event contract documented in [SPEC.md](SPEC.md).

---

## Track 2: Data Analytics & Dashboard Contributors (`analytics-olap/`, `dashboard/`)

1. Create and activate a virtual environment:
   ```bash
   python -m venv .venv
   # Linux/macOS:
   source .venv/bin/activate
   # Windows PowerShell:
   .\.venv\Scripts\Activate.ps1
   ```
2. Install analytics and dashboard dependencies:
   ```bash
   pip install -r analytics-olap/requirements.txt
   pip install -r dashboard/requirements.txt
   ```
3. Run the `pytest` suite (creates ephemeral lakehouse fixtures, validates DuckDB SQL, anomaly Z-scores, and dbt transformations):
   ```bash
   cd analytics-olap
   pytest -v
   ```
4. Run the dbt models manually against `data/lake/`:
   ```bash
   cd analytics-olap/dbt_project
   dbt run --profiles-dir .
   dbt test --profiles-dir .
   ```
5. Launch the Streamlit analytics viewer or CLI report:
   ```bash
   # CLI report
   python dashboard/cli_report.py --lake-dir data/lake

   # Streamlit UI
   streamlit run dashboard/app.py
   ```

**Analytics Guidelines:**
- Prefer DuckDB-native SQL (`read_json`, `read_parquet`, `hive_partitioning=true`, window functions) over pulling large datasets into Python memory.
- Keep `analytics-olap/sql/` scripts and `analytics-olap/dbt_project/models/` synchronized.
- Every PR modifying `analytics-olap/` or `dashboard/` must pass `pytest`.

---

## Pull Request Process

1. Pick an open issue from [ROADMAP.md](ROADMAP.md) or GitHub Issues (tagged `[Track: Java]` or `[Track: Data Analytics]`).
2. Create a descriptive branch (`feat/java-parquet-writer`, `feat/analytics-p95-mart`).
3. Ensure CI checks (`java-test` and `analytics-test`) pass.
4. Open a PR using the repository pull request template.
