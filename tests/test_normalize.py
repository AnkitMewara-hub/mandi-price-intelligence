import pandas as pd

from mandi_pipeline.transform.normalize import normalize_raw_records, parse_arrival_date, parse_numeric


def test_parse_arrival_date_variants():
    assert parse_arrival_date("28/12/2026") == "2026-12-28"
    assert parse_arrival_date("2026-12-28") == "2026-12-28"
    assert parse_arrival_date("28-12-2026") == "2026-12-28"
    assert parse_arrival_date("invalid") is None


def test_parse_numeric_messy():
    assert parse_numeric("2,450") == 2450.0
    assert parse_numeric("NR") is None
    assert parse_numeric("") is None
    assert parse_numeric(None) is None


def test_normalize_messy_crop_and_mandi_aliases():
    df_raw = pd.DataFrame(
        [
            {
                "state": "  uttar pradesh ",
                "district": "Allahabad",
                "market": "  ALLAHABAD(APMC) ",
                "commodity": "Paddy(Dhan)(Common)",
                "arrival_date": "15/12/2026",
                "min_price": "2100",
                "max_price": "2350",
                "modal_price": "2250",
            },
            {
                "state": "Uttar Pradesh",
                "district": "Lucknow",
                "market": "lucknw",  # typo -> fuzzy match
                "commodity": "  gehun ",  # Hindi alias
                "arrival_date": "15-12-2026",
                "min_price": "2200",
                "max_price": "2500",
                "modal_price": "2350",
            },
        ]
    )
    out = normalize_raw_records(df_raw)
    assert out.loc[0, "market_canonical"] == "Prayagraj Mandi"
    assert out.loc[0, "commodity_canonical"] == "Paddy"
    assert out.loc[0, "arrival_date"] == "2026-12-15"
    assert out.loc[1, "market_canonical"] == "Lucknow Mandi"
    assert out.loc[1, "commodity_canonical"] == "Wheat"
    assert out.loc[1, "market_match_type"] in {"exact_alias", "fuzzy"}
