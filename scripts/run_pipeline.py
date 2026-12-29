from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT))

from mandi_pipeline.query.analytics import MandiAnalytics
from mandi_pipeline.transform.pipeline import run_local_etl


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Mandi Price Intelligence ETL pipeline.")
    parser.add_argument("--state", default="Uttar Pradesh")
    parser.add_argument("--start-date", default=None, help="Optional backfill start date YYYY-MM-DD")
    parser.add_argument("--end-date", default=None, help="Optional backfill end date YYYY-MM-DD")
    parser.add_argument("--backfill", action="store_true", help="Flag run as historical backfill")
    parser.add_argument(
        "--idempotency-check",
        action="store_true",
        help="Re-run ETL immediately and assert row count stays identical",
    )
    args = parser.parse_args()

    print(f"[ETL] Running pipeline for state='{args.state}' range={args.start_date}..{args.end_date}")
    manifest_1 = run_local_etl(
        state=args.state,
        start_date=args.start_date,
        end_date=args.end_date,
        backfill_mode=args.backfill,
    )
    print(json.dumps(manifest_1, indent=2))

    if args.idempotency_check:
        analytics = MandiAnalytics()
        rows_after_run1 = len(analytics.load_curated(state=args.state))
        manifest_2 = run_local_etl(
            state=args.state,
            start_date=args.start_date,
            end_date=args.end_date,
            backfill_mode=args.backfill,
        )
        rows_after_run2 = len(analytics.load_curated(state=args.state))
        print(f"\n[IDEMPOTENCY] Run 1 total rows: {rows_after_run1:,} | Run 2 total rows: {rows_after_run2:,}")
        assert rows_after_run1 == rows_after_run2, "IDEMPOTENCY FAILED: row count changed on rerun!"
        assert manifest_1["curated_rows_written"] == manifest_2["curated_rows_written"]
        print("[IDEMPOTENCY] PASSED - zero duplicates introduced on re-execution!")


if __name__ == "__main__":
    main()
