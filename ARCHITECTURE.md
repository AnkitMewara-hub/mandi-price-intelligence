# Architecture & Design Decisions

## Data Flow

```mermaid
flowchart LR
    A["data.gov.in Agmarknet API"] --> L["Ingest (CLI / AWS Lambda)"]
    W["Open-Meteo Weather API"] --> L
    L --> R["Raw Zone (JSON, date/state partitioned)"]
    R --> T["ETL (Pandas/PyArrow local -> AWS Glue PySpark)"]
    T --> Q["Quarantine Zone (Bad Prices + DQ Reason Codes)"]
    T --> C["Curated Zone (Snappy Parquet, state/arrival_date)"]
    C --> D["DuckDB / PyArrow / AWS Athena (Partition Projection)"]
    D --> F["FastAPI REST API"]
    F --> U["Web Dashboard"]
    T --> M["Monitoring & Alerts (Freshness, DQ, Price Shock, SNS)"]
```

## Core Data Engineering Pillars

1. **Messy Data Normalization** (`transform/normalize.py`)
   - Canonicalizes mandi names (`Allahabad(APMC)` → `Prayagraj Mandi`, `Lko Mandi` → `Lucknow Mandi`, typos via fuzzy matching) and crop names (`Gehun` → `Wheat`, `Paddy(Dhan)(Common)` → `Paddy`, `Aloo` → `Potato`).
   - Parses inconsistent date formats (`DD/MM/YYYY`, `YYYY-MM-DD`, `DD-MM-YYYY`) into ISO `YYYY-MM-DD`.
   - Preserves `raw_*` lineage and match telemetry (`exact_alias`, `fuzzy`, `raw_fallback`).

2. **Quarantine-Based Data Quality Engine** (`transform/quality.py`)
   - Never silently drops bad data. Every failing row is routed to `quarantine/mandi_prices/state=<slug>/arrival_date=<date>/bad_records.parquet` with exact pipe-delimited `dq_reasons`:
     - `MISSING_REQUIRED_FIELD`, `INVALID_DATE`, `NON_NUMERIC_PRICE`, `NON_POSITIVE_PRICE`, `MIN_GT_MAX`, `MODAL_OUT_OF_BOUNDS`, `OUTLIER_SPIKE_HIGH` (>4× median), `OUTLIER_DROP_LOW` (<0.25× median).

3. **Idempotency & Safe Backfill** (`transform/dedup.py` + `storage.py` + `aws/glue/mandi_etl_glue.py`)
   - Deterministic composite key `record_id = sha256(state_slug|market_canonical|commodity_canonical|arrival_date)[:24]`.
   - Atomic temp-file-then-rename partition writes locally; `spark.sql.sources.partitionOverwriteMode=dynamic` in AWS Glue.
   - Re-running the same date window or backfilling past dates produces **zero duplicates**.

4. **Partitioning & Query Cost Reduction**
   - Hive layout: `state=<slug>/arrival_date=<YYYY-MM-DD>/data.parquet` (Snappy compressed).
   - Athena uses **Partition Projection**, eliminating Glue Crawler charges and manual `MSCK REPAIR TABLE`.
   - Typical 7-day, 5-column query prunes >92% of partitions and cuts scanned bytes dramatically vs unpartitioned CSV.

5. **Monitoring & Cost Safety**
   - Freshness SLA check alerts when latest arrival date lags beyond 36h.
   - Quarantine rate alarm fires if >25% of incoming rows fail DQ.
   - AWS SAM template includes a **Day-1 AWS Budgets billing alert** (`$5/mo` cap, alert at 80%).
