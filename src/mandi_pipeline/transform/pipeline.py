from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from config.settings import Settings, get_settings, state_to_slug
from mandi_pipeline.monitoring.alerts import evaluate_and_emit_alerts
from mandi_pipeline.storage import DataStore
from mandi_pipeline.transform.dedup import deduplicate_records
from mandi_pipeline.transform.enrich import enrich_mandi_prices
from mandi_pipeline.transform.normalize import normalize_raw_records
from mandi_pipeline.transform.quality import run_quality_checks

logger = logging.getLogger(__name__)

CURATED_COLUMNS = [
    "record_id",
    "state_name",
    "district",
    "market_canonical",
    "commodity_canonical",
    "variety",
    "grade",
    "min_price",
    "max_price",
    "modal_price",
    "arrivals_tonnes",
    "lat",
    "lon",
    "is_imputed",
    "temp_max_c",
    "temp_min_c",
    "rainfall_mm",
    "humidity_pct",
    "weather_source",
    "prev_modal_price",
    "dod_change_pct",
    "rolling_7d_avg",
    "rolling_30d_avg",
    "pct_vs_7d_avg",
    "price_signal",
    "best_nearby_mandi",
    "best_nearby_price",
    "nearby_gain_inr",
    "nearby_distance_km",
    "commodity_match_type",
    "market_match_type",
    "raw_commodity",
    "raw_market",
    "source_file",
    "pipeline_run_id",
]


def load_raw_dataframe(
    store: DataStore,
    state: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
) -> tuple[pd.DataFrame, int]:
    files = store.list_raw_files(state=state, start_date=start_date, end_date=end_date)
    all_rows: list[dict[str, Any]] = []
    for path in files:
        payload = json.loads(path.read_text(encoding="utf-8"))
        for rec in payload.get("records", []):
            row = dict(rec)
            row["_source_file"] = path.name
            all_rows.append(row)
    return pd.DataFrame(all_rows), len(files)


def load_weather_dataframe(settings: Settings, state: str | None = None) -> pd.DataFrame:
    if not settings.weather_dir.exists():
        return pd.DataFrame()
    frames: list[pd.DataFrame] = []
    pattern = f"weather_{state_to_slug(state)}*.parquet" if state else "weather_*.parquet"
    for path in sorted(settings.weather_dir.glob(pattern)):
        frames.append(pd.read_parquet(path))
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def run_local_etl(
    state: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    settings: Settings | None = None,
    backfill_mode: bool = False,
) -> dict[str, Any]:
    """Execute full local Pandas ETL pipeline with idempotent partition overwrites.

    Steps:
      1. Read raw JSON batches from data/raw/
      2. Normalize spellings, aliases, dates, numeric values
      3. Run Data Quality rules -> split valid vs quarantine (bad records saved separately)
      4. Deduplicate valid records on deterministic composite record_id
      5. Fill missing days, join Open-Meteo weather, compute rolling alerts & nearby better mandi
      6. Atomically overwrite Hive-partitioned Parquet (`state=<slug>/arrival_date=<YYYY-MM-DD>/`)
      7. Persist run manifest, DQ report, and evaluate monitoring alerts
    """
    cfg = settings or get_settings()
    store = DataStore(cfg)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    started_at = datetime.now(timezone.utc)

    raw_df, raw_file_count = load_raw_dataframe(
        store,
        state=state,
        start_date=start_date,
        end_date=end_date,
    )
    if raw_df.empty:
        raise FileNotFoundError(
            f"No raw files found for state={state}, range={start_date}..{end_date}. "
            "Run scripts/run_ingest.py first."
        )

    raw_row_count = len(raw_df)

    # 1. Normalize messy names/dates/numbers
    norm_df = normalize_raw_records(raw_df)
    spellings_fixed = int(
        (norm_df["commodity_match_type"].isin(["exact_alias", "fuzzy"]) & (norm_df["raw_commodity"].str.strip() != norm_df["commodity_canonical"])).sum()
        + (norm_df["market_match_type"].isin(["exact_alias", "fuzzy"]) & (norm_df["raw_market"].str.strip() != norm_df["market_canonical"])).sum()
    )
    fuzzy_matches = int(
        (norm_df["commodity_match_type"] == "fuzzy").sum()
        + (norm_df["market_match_type"] == "fuzzy").sum()
    )

    # 2. Data Quality checks -> split valid vs quarantine
    valid_df, quarantine_df, dq_reason_counts = run_quality_checks(norm_df, cfg)
    quarantine_count = len(quarantine_df)
    quarantine_rate_pct = round((quarantine_count / raw_row_count) * 100.0, 2) if raw_row_count else 0.0

    # 3. Idempotent deduplication
    deduped_df, duplicates_removed = deduplicate_records(valid_df)

    # 4. Enrichment (missing-day imputation + weather + signals + nearby mandi)
    weather_df = load_weather_dataframe(cfg, state=state)
    enriched_df, imputed_rows = enrich_mandi_prices(deduped_df, weather_df, cfg)
    enriched_df["pipeline_run_id"] = run_id

    # 5. Filter written partitions if backfill date window was specified
    write_curated = enriched_df
    write_quarantine = quarantine_df.copy()
    if start_date:
        write_curated = write_curated.loc[write_curated["arrival_date"] >= start_date]
        write_quarantine = write_quarantine.loc[
            write_quarantine["arrival_date"].notna() & (write_quarantine["arrival_date"] >= start_date)
        ]
    if end_date:
        write_curated = write_curated.loc[write_curated["arrival_date"] <= end_date]
        write_quarantine = write_quarantine.loc[
            write_quarantine["arrival_date"].notna() & (write_quarantine["arrival_date"] <= end_date)
        ]

    # 6. Write atomically to Hive-partitioned Parquet (`state=.../arrival_date=.../`)
    # Keep partition keys (state, arrival_date) ONLY in the Hive path to match Athena/Glue rules
    # and prevent PyArrow large_string vs string merge conflicts in Pandas 3.
    curated_partitions = 0
    for (s_slug, a_date), part_df in write_curated.groupby(["state_slug", "arrival_date"], sort=True):
        out_part = part_df.copy()
        out_part["state_name"] = out_part["state"].astype(str)
        cols = [c for c in CURATED_COLUMNS if c in out_part.columns]
        store.write_partition_parquet(
            zone="curated",
            dataset="mandi_prices",
            state_slug=str(s_slug),
            arrival_date=str(a_date),
            df=out_part[cols].reset_index(drop=True),
            filename="data.parquet",
        )
        curated_partitions += 1

    quarantine_partitions = 0
    if not write_quarantine.empty:
        write_quarantine["pipeline_run_id"] = run_id
        for (s_slug, a_date), q_df in write_quarantine.groupby(["state_slug", "arrival_date"], sort=True):
            q_out = q_df.copy()
            q_out["state_name"] = q_out["state"].astype(str)
            q_out["raw_arrival_date_value"] = q_out["raw_arrival_date"]
            q_out = q_out.drop(columns=[c for c in ("state", "arrival_date", "state_slug") if c in q_out.columns])
            store.write_partition_parquet(
                zone="quarantine",
                dataset="mandi_prices",
                state_slug=str(s_slug or "unknown"),
                arrival_date=str(a_date or "unknown"),
                df=q_out.reset_index(drop=True),
                filename="bad_records.parquet",
            )
            quarantine_partitions += 1

    elapsed_sec = round((datetime.now(timezone.utc) - started_at).total_seconds(), 2)
    latest_date = str(write_curated["arrival_date"].max()) if not write_curated.empty else None
    spike_count = int((write_curated["price_signal"] == "SPIKE").sum()) if not write_curated.empty else 0
    drop_count = int((write_curated["price_signal"] == "DROP").sum()) if not write_curated.empty else 0
    better_nearby_count = (
        int(write_curated["best_nearby_mandi"].notna().sum()) if not write_curated.empty else 0
    )

    manifest: dict[str, Any] = {
        "run_id": run_id,
        "status": "SUCCESS",
        "mode": "backfill" if backfill_mode else "full_or_incremental",
        "state_filter": state or "ALL",
        "date_range": {
            "start": str(write_curated["arrival_date"].min()) if not write_curated.empty else start_date,
            "end": latest_date,
        },
        "raw_files_processed": raw_file_count,
        "raw_rows_processed": raw_row_count,
        "valid_rows_before_dedup": len(valid_df),
        "duplicates_removed": duplicates_removed,
        "quarantined_rows": quarantine_count,
        "quarantine_rate_pct": quarantine_rate_pct,
        "dq_reason_breakdown": dq_reason_counts,
        "spellings_normalized": spellings_fixed,
        "fuzzy_matches_resolved": fuzzy_matches,
        "missing_days_imputed": imputed_rows,
        "curated_rows_written": len(write_curated),
        "curated_partitions_written": curated_partitions,
        "quarantine_partitions_written": quarantine_partitions,
        "signals": {
            "spike_rows": spike_count,
            "drop_rows": drop_count,
            "better_nearby_opportunities": better_nearby_count,
        },
        "elapsed_seconds": elapsed_sec,
        "finished_at_utc": datetime.now(timezone.utc).isoformat(),
    }

    # Persist latest manifest + append to run history
    store.write_json("metrics/latest_run.json", manifest)
    history_path = cfg.metrics_dir / "run_history.json"
    history: list[dict[str, Any]] = []
    if history_path.exists():
        history = json.loads(history_path.read_text(encoding="utf-8"))
    history.append(manifest)
    store.write_json("metrics/run_history.json", history[-50:])

    # Evaluate monitoring & anomaly alerts
    alerts = evaluate_and_emit_alerts(manifest, write_curated, cfg, store)
    manifest["alerts_triggered"] = len(alerts)
    store.write_json("metrics/latest_run.json", manifest)

    return manifest
