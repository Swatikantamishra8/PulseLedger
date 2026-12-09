.PHONY: help build test test-java test-analytics run-ingestor simulate dbt-run report dashboard up down clean

PYTHON ?= python
MVN ?= mvn
LAKE_DIR ?= data/lake
INGEST_URL ?= http://localhost:8080

help:
	@echo "PulseLedger DevEx Targets:"
	@echo "  make test            - Run both Java (mvn test) and Analytics (pytest) suites"
	@echo "  make test-java       - Run JUnit 5 tests in ingestion-java/"
	@echo "  make test-analytics  - Run pytest suite in analytics-olap/"
	@echo "  make build           - Package Java ingestion jar without skipping tests"
	@echo "  make run-ingestor    - Start Java 21 Virtual Threads ingestor locally (:8080)"
	@echo "  make simulate        - Send synthetic event burst + anomaly spikes to ingestor"
	@echo "  make dbt-run         - Run dbt-duckdb staging and mart models"
	@echo "  make report          - Print live DuckDB analytics & anomaly report to terminal"
	@echo "  make dashboard       - Launch Streamlit analytics viewer (:8501)"
	@echo "  make up              - Start full stack via docker-compose"
	@echo "  make down            - Stop docker-compose stack"

build:
	cd ingestion-java && $(MVN) -B package

test: test-java test-analytics

test-java:
	cd ingestion-java && $(MVN) -B test

test-analytics:
	cd analytics-olap && $(PYTHON) -m pytest -v

run-ingestor:
	cd ingestion-java && $(MVN) spring-boot:run

simulate:
	$(PYTHON) scripts/simulate_events.py --url $(INGEST_URL) --total 600 --concurrency 20 --anomaly-rate 0.05

dbt-run:
	cd analytics-olap/dbt_project && dbt run --profiles-dir . && dbt test --profiles-dir .

report:
	$(PYTHON) dashboard/cli_report.py --lake-dir $(LAKE_DIR) --ingestor-url $(INGEST_URL)

dashboard:
	streamlit run dashboard/app.py

up:
	docker-compose up --build

down:
	docker-compose down

clean:
	rm -rf ingestion-java/target analytics-olap/dbt_project/target analytics-olap/dbt_project/logs analytics-olap/*.duckdb*
