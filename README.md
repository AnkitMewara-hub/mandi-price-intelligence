# Mandi Price Intelligence Pipeline

End-to-end data engineering project that collects daily Indian mandi crop prices (Agmarknet / `data.gov.in`) and weather data (Open-Meteo), cleans messy records, isolates bad prices in a quarantine zone, detects sudden price spikes/drops, finds higher-paying nearby mandis, and serves insights through FastAPI + an interactive dashboard.

Designed **local-first (₹0 cost)** with Pandas/PyArrow/DuckDB and **AWS-ready** with Lambda, S3, Glue (PySpark), Athena (Partition Projection), CloudWatch, SNS, and a Day-1 Billing Alert.

---

## Quick Start (Runs Offline Right Now)

```bash
# 1. Install dependencies (optional if pandas, pyarrow, fastapi, uvicorn, pytest are already installed)
pip install -r requirements.txt

# 2. Generate 90 days of messy Uttar Pradesh mandi + weather data (raw layer)
python scripts/run_ingest.py --mode synthetic --state "Uttar Pradesh" --days 90

# 3. Run ETL + verify idempotency (runs twice and asserts zero duplicates)
python scripts/run_pipeline.py --state "Uttar Pradesh" --idempotency-check

# 4. Run backfill example for a past 7-day window
python scripts/run_pipeline.py --state "Uttar Pradesh" --start-date 2026-12-01 --end-date 2026-12-07 --backfill

# 5. Benchmark partition pruning & AWS Athena cost savings
python scripts/run_benchmark.py

# 6. Start FastAPI backend + Web Dashboard (http://127.0.0.1:8000)
python scripts/run_api.py
```

### Switch to Live `data.gov.in` + Open-Meteo APIs
1. Copy `.env.example` to `.env` and set `DATA_GOV_API_KEY` (free key from https://data.gov.in).
2. Run:
```bash
python scripts/run_ingest.py --mode live --state "Uttar Pradesh" --days 7
python scripts/run_pipeline.py --state "Uttar Pradesh"
```

---

## Project Structure

```
mandi-price-intelligence/
├── config/                   # Settings, state list, crop aliases, mandi coordinates
├── src/mandi_pipeline/
│   ├── storage.py            # Unified Local / S3 lakehouse storage layer
│   ├── ingest/               # Agmarknet API, Open-Meteo, synthetic messy generator, Lambda handler
│   ├── transform/            # Normalize, DQ quarantine, dedup, weather/signal/nearby enrichment
│   ├── query/                # DuckDB / PyArrow partitioned analytics + Athena cost benchmark
│   ├── monitoring/           # Freshness SLA, DQ spike, and price anomaly alerts (SNS/Webhook)
│   └── api/                  # FastAPI REST backend + static dashboard mount
├── dashboard/                # Responsive HTML/CSS/Chart.js dashboard
├── aws/
│   ├── glue/                 # Production PySpark Glue ETL (dynamic partition overwrite)
│   ├── athena/               # Partition-projected DDL + analytical queries
│   ├── sam/                  # SAM IaC (S3 lifecycle, Lambda cron, SNS, CloudWatch, Budget alert)
│   └── deploy.md             # Low-cost phased rollout guide
├── scripts/                  # CLI entrypoints for ingest, ETL, benchmark, API
└── tests/                    # Pytest suite (normalization, DQ, idempotency, enrichment, API)
```

---

## API Endpoints

| Endpoint | Purpose |
|---|---|
| `GET /` | Interactive web dashboard |
| `GET /api/overview` | KPIs, latest run stats, Athena scan reduction |
| `GET /api/trends?commodity=Onion&days=45` | Modal price vs 7-day rolling avg + rainfall |
| `GET /api/alerts?signal=SPIKE&days=7` | Sudden price spikes & drops (`±15%` vs 7d avg) |
| `GET /api/nearby` | Nearby mandis paying better rates (₹/qtl & distance km) |
| `GET /api/quarantine` | Caught bad records & DQ reason breakdown |
| `GET /api/pipeline/health` | Run manifest, history, alerts, cost benchmark |
| `POST /api/pipeline/run` | Trigger incremental or backfill ETL run |

---

## Running Tests

```bash
pytest -v
```

---

## AWS Deployment & Cost Discipline

See [aws/deploy.md](aws/deploy.md). Start locally with 1 state, set the **\$5/month AWS Budgets alert** from Day 1, use **Athena Partition Projection** (no Glue Crawler fees), and only enable AWS Glue when scaling to multiple states.

## Resume Bullet Template (Fill From `data/metrics/`)

After running `scripts/run_pipeline.py` and `scripts/run_benchmark.py`, grab exact numbers from `data/metrics/latest_run.json` and `data/metrics/benchmark.json`:

> *Built an idempotent daily Mandi Price Intelligence Pipeline (Python, Pandas/PyArrow, FastAPI, AWS Lambda/S3/Glue/Athena) processing **X** raw records across **Y** mandi-days, quarantining **Z%** bad prices (0/100x typos, min>max), eliminating duplicates via deterministic SHA-256 keys & dynamic partition overwrites, and reducing Athena query data scanned by **N%** using Hive-partitioned Snappy Parquet.*
