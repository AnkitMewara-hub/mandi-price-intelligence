from __future__ import annotations

import math

import numpy as np
import pandas as pd

from config.settings import Settings, get_settings, load_mandi_registry


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in kilometers between two lat/lon points."""
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlmb = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2.0) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlmb / 2.0) ** 2
    return 2.0 * r * math.asin(math.sqrt(a))


def fill_missing_days(df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """Create a continuous daily calendar per (state, market, commodity) and forward-fill gaps.

    Marks synthetic gap-filled rows with `is_imputed = True` so analysts and models know
    which days had no reported mandi arrival.
    """
    if df.empty:
        out = df.copy()
        out["is_imputed"] = pd.Series(dtype=bool)
        return out, 0

    work = df.copy()
    work["is_imputed"] = False
    work["_dt"] = pd.to_datetime(work["arrival_date"])

    min_dt = work["_dt"].min()
    max_dt = work["_dt"].max()
    full_dates = pd.date_range(min_dt, max_dt, freq="D")

    group_cols = ["state", "state_slug", "district", "market_canonical", "commodity_canonical"]
    meta_cols = ["variety", "grade", "lat", "lon", "min_price", "max_price", "modal_price"]

    filled_frames: list[pd.DataFrame] = []
    for keys, grp in work.groupby(group_cols, sort=False):
        grp_sorted = grp.sort_values("_dt").set_index("_dt")
        reindexed = grp_sorted.reindex(full_dates)
        # Flag newly created gap rows
        imputed_mask = reindexed["record_id"].isna()
        if imputed_mask.any():
            for col_name, key_val in zip(group_cols, keys):
                reindexed[col_name] = key_val
            for col in meta_cols:
                if col in reindexed.columns:
                    reindexed[col] = reindexed[col].ffill().bfill()
            reindexed["is_imputed"] = imputed_mask.astype(bool)
            reindexed["arrivals_tonnes"] = reindexed["arrivals_tonnes"].fillna(0.0)
            reindexed["arrival_date"] = reindexed.index.strftime("%Y-%m-%d")
            reindexed["record_id"] = reindexed["record_id"].fillna(
                reindexed["state_slug"].astype(str)
                + "|"
                + reindexed["market_canonical"].astype(str)
                + "|"
                + reindexed["commodity_canonical"].astype(str)
                + "|"
                + reindexed["arrival_date"].astype(str)
                + "|imputed"
            )
            reindexed["commodity_match_type"] = reindexed["commodity_match_type"].fillna("imputed")
            reindexed["market_match_type"] = reindexed["market_match_type"].fillna("imputed")
            reindexed["source_file"] = reindexed["source_file"].fillna("forward_fill")
        else:
            reindexed["is_imputed"] = False

        reindexed = reindexed.reset_index(drop=True)
        filled_frames.append(reindexed)

    result = pd.concat(filled_frames, ignore_index=True)
    imputed_count = int(result["is_imputed"].sum())
    return result, imputed_count


def join_weather(df: pd.DataFrame, weather_df: pd.DataFrame | None) -> pd.DataFrame:
    if df.empty:
        return df.copy()
    work = df.copy()
    if weather_df is None or weather_df.empty:
        for col in ("temp_max_c", "temp_min_c", "rainfall_mm", "humidity_pct"):
            work[col] = np.nan
        work["weather_source"] = "unavailable"
        return work

    w = weather_df.drop_duplicates(subset=["market_canonical", "arrival_date"], keep="last").copy()
    keep_cols = [
        "market_canonical",
        "arrival_date",
        "temp_max_c",
        "temp_min_c",
        "rainfall_mm",
        "humidity_pct",
        "weather_source",
    ]
    w = w[[c for c in keep_cols if c in w.columns]]
    merged = work.merge(w, on=["market_canonical", "arrival_date"], how="left")
    merged["weather_source"] = merged["weather_source"].fillna("unavailable")
    return merged


def compute_price_signals(df: pd.DataFrame, settings: Settings | None = None) -> pd.DataFrame:
    """Compute rolling averages, DoD / 7d percentage change, and sudden spike/drop flags."""
    cfg = settings or get_settings()
    if df.empty:
        return df.copy()

    work = (
        df.sort_values(["state_slug", "market_canonical", "commodity_canonical", "arrival_date"])
        .reset_index(drop=True)
        .copy()
    )
    grp = work.groupby(["state_slug", "market_canonical", "commodity_canonical"], sort=False)

    work["prev_modal_price"] = grp["modal_price"].shift(1)
    work["dod_change_pct"] = (
        (work["modal_price"] - work["prev_modal_price"]) / work["prev_modal_price"].replace(0, np.nan)
    ) * 100.0

    # Shift 1 before rolling so current day shock is compared against prior 7-day baseline
    work["rolling_7d_avg"] = grp["modal_price"].transform(
        lambda s: s.shift(1).rolling(window=7, min_periods=2).mean()
    )
    work["rolling_30d_avg"] = grp["modal_price"].transform(
        lambda s: s.shift(1).rolling(window=30, min_periods=5).mean()
    )
    work["pct_vs_7d_avg"] = (
        (work["modal_price"] - work["rolling_7d_avg"]) / work["rolling_7d_avg"].replace(0, np.nan)
    ) * 100.0

    # Classify sudden spike / drop alerts
    conditions = [
        work["pct_vs_7d_avg"] >= cfg.price_spike_threshold_pct,
        work["pct_vs_7d_avg"] <= cfg.price_drop_threshold_pct,
    ]
    choices = ["SPIKE", "DROP"]
    work["price_signal"] = np.select(conditions, choices, default="NORMAL")

    for col in ("dod_change_pct", "rolling_7d_avg", "rolling_30d_avg", "pct_vs_7d_avg"):
        work[col] = work[col].round(2)

    return work


def compute_best_nearby_mandi(df: pd.DataFrame, settings: Settings | None = None) -> pd.DataFrame:
    """For each (date, commodity, mandi), find the best higher-paying mandi within radius."""
    cfg = settings or get_settings()
    if df.empty:
        return df.copy()

    # Precompute pairwise mandi distances from registry once (fast O(M^2))
    registry = load_mandi_registry()
    coords = {m["canonical_name"]: (float(m["lat"]), float(m["lon"])) for m in registry}
    nearby_map: dict[str, list[tuple[str, float]]] = {}
    for m_name, (lat1, lon1) in coords.items():
        neighbors: list[tuple[str, float]] = []
        for other, (lat2, lon2) in coords.items():
            if other == m_name:
                continue
            dist = haversine_km(lat1, lon1, lat2, lon2)
            if dist <= cfg.nearby_radius_km:
                neighbors.append((other, round(dist, 1)))
        neighbors.sort(key=lambda x: x[1])
        nearby_map[m_name] = neighbors

    work = df.reset_index(drop=True).copy()
    best_name: list[str | None] = [None] * len(work)
    best_price: list[float | None] = [None] * len(work)
    best_diff: list[float | None] = [None] * len(work)
    best_dist: list[float | None] = [None] * len(work)

    # Group by (arrival_date, commodity_canonical) to compare prices across mandis on same day
    for _, grp in work.groupby(["arrival_date", "commodity_canonical"], sort=False):
        price_by_mandi = dict(zip(grp["market_canonical"], grp["modal_price"]))
        for idx, market, modal in zip(grp.index, grp["market_canonical"], grp["modal_price"]):
            candidate_name = None
            candidate_price = float(modal)
            candidate_dist = None
            for nb_name, nb_dist in nearby_map.get(market, []):
                nb_price = price_by_mandi.get(nb_name)
                if nb_price is not None and nb_price > candidate_price:
                    candidate_name = nb_name
                    candidate_price = float(nb_price)
                    candidate_dist = nb_dist
            diff = candidate_price - float(modal)
            if candidate_name is not None and diff >= cfg.min_better_price_diff_inr:
                best_name[idx] = candidate_name
                best_price[idx] = round(candidate_price, 2)
                best_diff[idx] = round(diff, 2)
                best_dist[idx] = candidate_dist

    work["best_nearby_mandi"] = best_name
    work["best_nearby_price"] = best_price
    work["nearby_gain_inr"] = best_diff
    work["nearby_distance_km"] = best_dist
    return work


def enrich_mandi_prices(
    df: pd.DataFrame,
    weather_df: pd.DataFrame | None = None,
    settings: Settings | None = None,
) -> tuple[pd.DataFrame, int]:
    filled, imputed_count = fill_missing_days(df)
    with_weather = join_weather(filled, weather_df)
    with_signals = compute_price_signals(with_weather, settings)
    enriched = compute_best_nearby_mandi(with_signals, settings)
    return enriched, imputed_count
