from __future__ import annotations

import pandas as pd

from config.settings import Settings, get_settings

# Fallback sanity bounds (INR/quintal) when too few rows exist to compute a commodity median
DEFAULT_PRICE_BOUNDS_INR: dict[str, tuple[float, float]] = {
    "Wheat": (1000.0, 6000.0),
    "Potato": (250.0, 6500.0),
    "Onion": (300.0, 12000.0),
    "Tomato": (200.0, 15000.0),
    "Paddy": (1000.0, 7500.0),
    "Mustard": (2500.0, 12000.0),
    "Arhar Dal": (4000.0, 20000.0),
    "Chana": (2500.0, 14000.0),
}


def run_quality_checks(
    df: pd.DataFrame,
    settings: Settings | None = None,
    historical_medians: dict[str, float] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, int]]:
    """Split normalized records into (valid_df, quarantine_df, reason_counts).

    Checks enforced:
      1. MISSING_REQUIRED_FIELD: state, market, commodity missing
      2. INVALID_DATE: unparseable arrival_date
      3. NON_NUMERIC_PRICE: min/max/modal could not parse to float
      4. NON_POSITIVE_PRICE: any price <= 0
      5. MIN_GT_MAX: min_price > max_price
      6. MODAL_OUT_OF_BOUNDS: modal_price far outside [min_price, max_price]
      7. OUTLIER_SPIKE_HIGH: modal_price > outlier_ratio_high * commodity median (catches 10x/100x typos)
      8. OUTLIER_DROP_LOW: modal_price < outlier_ratio_low * commodity median (catches /10, /100 typos)
    """
    cfg = settings or get_settings()
    if df.empty:
        return df.copy(), df.copy(), {}

    work = df.copy()
    # Compute robust per-commodity median using positive prices only
    positive_mask = work["modal_price"].notna() & (work["modal_price"] > 0)
    batch_medians = (
        work.loc[positive_mask]
        .groupby("commodity_canonical")["modal_price"]
        .median()
        .to_dict()
    )
    medians = dict(batch_medians)
    if historical_medians:
        # Historical medians take priority for small incremental daily batches
        medians.update(historical_medians)

    reasons_list: list[str] = []
    reason_counts: dict[str, int] = {}

    for row in work.itertuples(index=False):
        row_reasons: list[str] = []

        if not row.state or not row.market_canonical or not row.commodity_canonical:
            row_reasons.append("MISSING_REQUIRED_FIELD")

        if not row.arrival_date:
            row_reasons.append("INVALID_DATE")

        min_p = row.min_price
        max_p = row.max_price
        modal_p = row.modal_price

        if min_p is None or max_p is None or modal_p is None or pd.isna(min_p) or pd.isna(max_p) or pd.isna(modal_p):
            row_reasons.append("NON_NUMERIC_PRICE")
        else:
            if min_p <= 0 or max_p <= 0 or modal_p <= 0:
                row_reasons.append("NON_POSITIVE_PRICE")
            if min_p > max_p:
                row_reasons.append("MIN_GT_MAX")
            # Allow slight 5% rounding tolerance between modal and [min, max]
            if min_p > 0 and max_p > 0 and min_p <= max_p:
                if modal_p < min_p * 0.95 or modal_p > max_p * 1.05:
                    row_reasons.append("MODAL_OUT_OF_BOUNDS")

            # Statistical outlier check against commodity median or fallback bounds
            med = medians.get(row.commodity_canonical)
            if modal_p > 0 and med and med > 0:
                if modal_p > med * cfg.outlier_ratio_high:
                    row_reasons.append("OUTLIER_SPIKE_HIGH")
                elif modal_p < med * cfg.outlier_ratio_low:
                    row_reasons.append("OUTLIER_DROP_LOW")
            elif modal_p > 0 and row.commodity_canonical in DEFAULT_PRICE_BOUNDS_INR:
                low_b, high_b = DEFAULT_PRICE_BOUNDS_INR[row.commodity_canonical]
                if modal_p > high_b:
                    row_reasons.append("OUTLIER_SPIKE_HIGH")
                elif modal_p < low_b:
                    row_reasons.append("OUTLIER_DROP_LOW")

        for r in row_reasons:
            reason_counts[r] = reason_counts.get(r, 0) + 1
        reasons_list.append("|".join(row_reasons))

    work["dq_reasons"] = reasons_list
    work["is_valid"] = work["dq_reasons"] == ""

    valid_df = work.loc[work["is_valid"]].drop(columns=["dq_reasons", "is_valid"]).reset_index(drop=True)
    quarantine_df = work.loc[~work["is_valid"]].drop(columns=["is_valid"]).reset_index(drop=True)

    return valid_df, quarantine_df, reason_counts
