from __future__ import annotations

import argparse
import sys
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT))

from config.settings import get_settings, state_to_slug
from mandi_pipeline.ingest.agmarknet_client import AgmarknetClient
from mandi_pipeline.ingest.synthetic_generator import generate_messy_mandi_dataset
from mandi_pipeline.ingest.weather_client import OpenMeteoClient
from mandi_pipeline.storage import DataStore


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest daily mandi prices and weather data.")
    parser.add_argument("--mode", choices=["synthetic", "live"], default="synthetic")
    parser.add_argument("--state", default="Uttar Pradesh")
    parser.add_argument("--days", type=int, default=90, help="Number of days ending yesterday (default: 90)")
    parser.add_argument("--start-date", default=None, help="Override start date YYYY-MM-DD")
    parser.add_argument("--end-date", default=None, help="Override end date YYYY-MM-DD")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    settings = get_settings()
    store = DataStore(settings)

    end_dt = date.fromisoformat(args.end_date) if args.end_date else (date.today() - timedelta(days=1))
    start_dt = date.fromisoformat(args.start_date) if args.start_date else (end_dt - timedelta(days=args.days - 1))
    start_str, end_str = start_dt.isoformat(), end_dt.isoformat()

    print(f"[INGEST] mode={args.mode} state='{args.state}' range={start_str}..{end_str}")

    if args.mode == "synthetic":
        raw_by_date, weather_df = generate_messy_mandi_dataset(
            state=args.state,
            start_date=start_str,
            end_date=end_str,
            seed=args.seed,
        )
        total_rows = 0
        for dt_str, recs in sorted(raw_by_date.items()):
            store.write_raw_batch(args.state, dt_str, recs, source="agmarknet", batch_id="seed")
            total_rows += len(recs)

        weather_path = settings.weather_dir / f"weather_{state_to_slug(args.state)}.parquet"
        weather_df.to_parquet(weather_path, index=False, compression="snappy")
        print(f"[DONE] Wrote {len(raw_by_date)} raw JSON partitions ({total_rows:,} messy records)")
        print(f"[DONE] Wrote weather parquet ({len(weather_df):,} rows) -> {weather_path}")
    else:
        client = AgmarknetClient(settings)
        weather_client = OpenMeteoClient(settings)
        cur = start_dt
        total_rows = 0
        written = 0
        while cur <= end_dt:
            dt_str = cur.isoformat()
            recs = client.fetch_daily_prices(state=args.state, arrival_date=dt_str)
            if recs:
                store.write_raw_batch(args.state, dt_str, recs, source="agmarknet", batch_id="live")
                total_rows += len(recs)
                written += 1
            cur += timedelta(days=1)

        weather_df = weather_client.fetch_daily_weather(args.state, start_str, end_str)
        if not weather_df.empty:
            weather_path = settings.weather_dir / f"weather_{state_to_slug(args.state)}.parquet"
            weather_df.to_parquet(weather_path, index=False, compression="snappy")
        print(f"[DONE] Live ingest complete: {written} date partitions, {total_rows:,} records.")


if __name__ == "__main__":
    main()
