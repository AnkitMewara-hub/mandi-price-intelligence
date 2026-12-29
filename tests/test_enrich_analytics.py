import pandas as pd

from mandi_pipeline.transform.enrich import (
    compute_best_nearby_mandi,
    compute_price_signals,
    fill_missing_days,
    haversine_km,
)


def test_haversine_lucknow_to_kanpur():
    dist = haversine_km(26.8467, 80.9462, 26.4499, 80.3319)
    assert 65 < dist < 85


def test_missing_days_imputed_and_spike_detected():
    rows = []
    for day in range(1, 10):
        if day == 5:
            continue  # simulate missing day
        price = 2000.0 if day < 9 else 2600.0  # +30% sudden spike on day 9
        rows.append(
            {
                "record_id": f"r-{day}",
                "state": "Uttar Pradesh",
                "state_slug": "uttar_pradesh",
                "district": "Lucknow",
                "market_canonical": "Lucknow Mandi",
                "commodity_canonical": "Onion",
                "variety": "FAQ",
                "grade": "FAQ",
                "arrival_date": f"2026-12-0{day}",
                "min_price": price - 100,
                "max_price": price + 100,
                "modal_price": price,
                "arrivals_tonnes": 50.0,
                "lat": 26.8467,
                "lon": 80.9462,
                "commodity_match_type": "exact_alias",
                "market_match_type": "exact_alias",
                "source_file": "test.json",
            }
        )
    df = pd.DataFrame(rows)
    filled, imputed = fill_missing_days(df)
    assert imputed == 1
    assert len(filled) == 9

    signals = compute_price_signals(filled)
    last_row = signals.sort_values("arrival_date").iloc[-1]
    assert last_row["price_signal"] == "SPIKE"
    assert last_row["pct_vs_7d_avg"] > 15.0


def test_best_nearby_mandi():
    # Intentionally use non-sequential index to guard against positional assignment bugs
    df = pd.DataFrame(
        [
            {
                "arrival_date": "2026-12-10",
                "commodity_canonical": "Potato",
                "market_canonical": "Lucknow Mandi",
                "modal_price": 1400.0,
            },
            {
                "arrival_date": "2026-12-10",
                "commodity_canonical": "Potato",
                "market_canonical": "Kanpur Mandi",
                "modal_price": 1620.0,
            },
        ],
        index=[17, 4],
    )
    out = compute_best_nearby_mandi(df)
    lko = out.loc[out["market_canonical"] == "Lucknow Mandi"].iloc[0]
    knp = out.loc[out["market_canonical"] == "Kanpur Mandi"].iloc[0]
    assert lko["best_nearby_mandi"] == "Kanpur Mandi"
    assert lko["nearby_gain_inr"] == 220.0
    assert lko["nearby_distance_km"] < 100
    assert pd.isna(knp["best_nearby_mandi"])
