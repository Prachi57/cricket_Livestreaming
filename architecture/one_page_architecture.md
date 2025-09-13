# One-Page Architecture (Batch + CDC + Streaming)

[ ASCII/Brief diagram ]

Sources:
- Historical DB (Postgres/MySQL) -> batch ingestion (Spark) -> Raw landing zone (parquet) -> Transform -> DW (Postgres)
- Source DB -> Debezium captures changes -> Kafka CDC topics -> Spark Structured Streaming CDC jobs -> Upsert into DW (SCD Type 2)
- Live match feed producers -> Kafka `live.raw_data_feed` -> Spark Structured Streaming -> processed topics + DW writes

Tools:
- Kafka/Zookeeper (Messaging)
- Debezium (CDC from MySQL/Postgres)
- Spark (Batch + Structured Streaming)
- Airflow (Orchestration)
- Postgres (Final DW / analytics DB)
- BI Tools / Databricks SQL (Analytics)

Batch vs Streaming Business Queries:
- Batch (historical, heavy aggregations): top players over seasons, overall venue metrics, long-term rankings, heavy recomputations
- Streaming (real-time, low-latency): current match scoreboard, partnerships, per-over runs (sliding window), live player form (last N matches live), immediate SCD propagation

Example segregation:
- Player career stats (batch)
- Player last 10 matches ranking (streaming incremental + batch refresh)
- Home vs Away aggregates (batch)
- Live partnership and per-over rates (streaming)
