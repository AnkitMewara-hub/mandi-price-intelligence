from pathlib import Path

from config.settings import Settings
from mandi_pipeline.ingest.synthetic_generator import generate_messy_mandi_dataset
from mandi_pipeline.query.analytics import MandiAnalytics
from mandi_pipeline.storage import DataStore
from mandi_pipeline.transform.pipeline import run_local_etl


def test_pipeline_idempotency_and_backfill(tmp_path: Path):
    cfg = Settings(data_dir=tmp_path, storage_mode="local")
    store = DataStore(cfg)

    raw_by_date, weather_df = generate_messy_mandi_dataset(
        state="Uttar Pradesh",
        start_date="2026-12-01",
        end_date="2026-12-10",
        seed=7,
    )
    for dt, recs in raw_by_date.items():
        store.write_raw_batch("Uttar Pradesh", dt, recs, source="agmarknet", batch_id="test")
    weather_df.to_parquet(cfg.weather_dir / "weather_uttar_pradesh.parquet", index=False)

    # First run
    m1 = run_local_etl(state="Uttar Pradesh", settings=cfg)
    analytics = MandiAnalytics(cfg)
    df1 = analytics.load_curated(state="Uttar Pradesh")

    # Second run (same data -> must NOT duplicate rows)
    m2 = run_local_etl(state="Uttar Pradesh", settings=cfg)
    df2 = analytics.load_curated(state="Uttar Pradesh")

    assert len(df1) == len(df2)
    assert m1["curated_rows_written"] == m2["curated_rows_written"]
    assert df2["record_id"].nunique() == len(df2)

    # Backfill a 3-day slice -> total row count remains invariant
    run_local_etl(
        state="Uttar Pradesh",
        start_date="2026-12-04",
        end_date="2026-12-06",
        settings=cfg,
        backfill_mode=True,
    )
    df3 = analytics.load_curated(state="Uttar Pradesh")
    assert len(df3) == len(df1)
    assert df3["record_id"].nunique() == len(df3)
