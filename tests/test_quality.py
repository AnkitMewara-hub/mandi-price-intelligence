import pandas as pd

from mandi_pipeline.transform.normalize import normalize_raw_records
from mandi_pipeline.transform.quality import run_quality_checks


def test_quality_checks_quarantine_bad_prices():
    df_raw = pd.DataFrame(
        [
            # Good baseline rows
            *[
                {
                    "state": "Uttar Pradesh",
                    "district": "Lucknow",
                    "market": "Lucknow Mandi",
                    "commodity": "Wheat",
                    "arrival_date": f"2026-12-0{i}",
                    "min_price": "2200",
                    "max_price": "2500",
                    "modal_price": "2350",
                }
                for i in range(1, 6)
            ],
            # Zero price -> quarantine
            {
                "state": "Uttar Pradesh",
                "district": "Lucknow",
                "market": "Lucknow Mandi",
                "commodity": "Wheat",
                "arrival_date": "2026-12-06",
                "min_price": "2200",
                "max_price": "2500",
                "modal_price": "0",
            },
            # 100x decimal typo -> quarantine
            {
                "state": "Uttar Pradesh",
                "district": "Lucknow",
                "market": "Lucknow Mandi",
                "commodity": "Wheat",
                "arrival_date": "2026-12-07",
                "min_price": "2200",
                "max_price": "250000",
                "modal_price": "235000",
            },
            # min_price > max_price -> quarantine
            {
                "state": "Uttar Pradesh",
                "district": "Lucknow",
                "market": "Lucknow Mandi",
                "commodity": "Wheat",
                "arrival_date": "2026-12-08",
                "min_price": "2900",
                "max_price": "2100",
                "modal_price": "2400",
            },
            # Non-numeric modal price -> quarantine
            {
                "state": "Uttar Pradesh",
                "district": "Lucknow",
                "market": "Lucknow Mandi",
                "commodity": "Wheat",
                "arrival_date": "2026-12-09",
                "min_price": "2200",
                "max_price": "2500",
                "modal_price": "NR",
            },
        ]
    )

    norm = normalize_raw_records(df_raw)
    valid_df, quarantine_df, reasons = run_quality_checks(norm)

    assert len(valid_df) == 5
    assert len(quarantine_df) == 4
    assert reasons.get("NON_POSITIVE_PRICE", 0) >= 1
    assert reasons.get("OUTLIER_SPIKE_HIGH", 0) >= 1
    assert reasons.get("MIN_GT_MAX", 0) >= 1
    assert reasons.get("NON_NUMERIC_PRICE", 0) >= 1
