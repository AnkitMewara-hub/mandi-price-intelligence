# AWS Deployment Guide (Low-Cost / Free-Tier First)

## Phase 1 — Weeks 1–2 (Local, ₹0 cost)
1. Pick **one state** (`Uttar Pradesh` default).
2. Run ingestion + Pandas ETL locally (`scripts/run_ingest.py` → `scripts/run_pipeline.py`).
3. Verify messy spelling cleanup, quarantine isolation, idempotency (run twice → identical row count!), and backfill.
4. Run `scripts/run_benchmark.py` to record real scan reduction metrics.

## Phase 2 — AWS Day 1 (Billing Alert First!)
Before deploying compute, deploy the SAM stack which creates:
- Encrypted S3 bucket with lifecycle tiering (`raw/` moves to `STANDARD_IA` after 30 days)
- **AWS Budgets \$5/month billing alert** (emails you at 80% = \$4)
- SNS topic for failure & late-data alerts
- Lambda daily ingest (`06:30 IST`) + CloudWatch Error alarm

```bash
cd aws/sam
sam build
sam deploy --guided \
  --parameter-overrides \
    BucketName=mandi-price-intel-<your-unique-id> \
    DataGovApiKey=<your-data-gov-in-key> \
    AlertEmail=<your-email> \
    MonthlyBudgetUsd=5
```

Confirm the SNS subscription email immediately.

## Phase 3 — Athena (No Glue Crawler Needed!)
1. Open Amazon Athena → Query Editor.
2. Replace `<YOUR_BUCKET>` in `aws/athena/create_tables.sql` and run it.
   - Because it uses **Partition Projection**, you skip Glue Crawler charges completely!
3. Run queries from `aws/athena/analytical_queries.sql` and inspect the **"Data scanned"** metric in Athena UI — screenshot it for your README/portfolio.

## Phase 4 — Optional AWS Glue (Multi-State Scale)
Only enable `aws/glue/mandi_etl_glue.py` when scaling past 5+ states or multi-year historical data:
- Use `G.1X` with `2` workers and set **Job Timeout = 15 min** to prevent runaway bills.
- Dynamic partition overwrite guarantees safe, duplicate-free backfills.
