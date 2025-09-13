# Real-time Cricket Analytics Platform (Sample Project)

This project is a reference implementation scaffolding for a real-time cricket analytics platform.
It contains sample configurations, Spark Structured Streaming jobs, CDC integration notes (Debezium+Kafka),
batch processing scripts, data model definitions, and orchestration examples (Airflow DAG).

## Contents
- `architecture/` - One-page architecture diagram + segregation of batch/streaming queries
- `infra/` - Docker Compose for local Kafka/Zookeeper/MySQL/Postgres/Debezium (bootstrap for local testing)
- `batch/` - Spark job (PySpark) for ingesting and transforming historical data, SCD Type 2 handling
- `cdc/` - Spark Structured Streaming job (PySpark) to consume Debezium CDC events from Kafka and upsert into dimension tables
- `streaming/` - Spark Structured Streaming job (PySpark) to process live ball-by-ball feeds and write analytics
- `airflow/` - Example Airflow DAG to orchestrate batch + streaming jobs
- `sample_data/` - Sample CSVs and SQL to load initial data
- `validation/` - Validation script that compares source and target history table and generates CSV report
- `utils/` - Shared utilities and config
- `docs/` - Additional notes and business queries mapping

## How to use (high level)
1. Start infra: `cd infra && docker-compose up -d`
2. Load sample data into MySQL/Postgres using provided SQL files in `sample_data/`
3. Start Spark jobs (examples provided as `spark-submit` commands in each folder)
4. Use Kafka producers simulation (included) to push live ball-by-ball events to `live.raw_data_feed`
5. Review outputs in the target database (Postgres) or CSV outputs in `outputs/`

## Notes & Constraints
- **Important**: Streaming and CDC consumer code uses Spark Structured Streaming (PySpark) per requirements — no vanilla Python Kafka consumers.
- These jobs are sample templates and intended for local testing and demonstration.

## Download
The project zip (this scaffold) is provided alongside this notebook.
