from __future__ import annotations

import re
from datetime import datetime
from difflib import get_close_matches
from typing import Any

import pandas as pd

from config.settings import load_commodity_aliases, load_mandi_registry, state_to_slug

_CLEAN_RE = re.compile(r"[^a-z0-9]+")


def clean_token(value: Any) -> str:
    """Normalize text for alias lookup (lowercase, collapse punctuation/spaces)."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    text = str(value).strip().lower()
    return _CLEAN_RE.sub(" ", text).strip()


def build_commodity_lookup() -> tuple[dict[str, str], list[str]]:
    lookup: dict[str, str] = {}
    for canonical, aliases in load_commodity_aliases().items():
        lookup[clean_token(canonical)] = canonical
        for alias in aliases:
            lookup[clean_token(alias)] = canonical
    return lookup, list(lookup.keys())


def build_mandi_lookup() -> tuple[dict[str, dict[str, Any]], list[str]]:
    lookup: dict[str, dict[str, Any]] = {}
    for mandi in load_mandi_registry():
        meta = {
            "market_canonical": mandi["canonical_name"],
            "district_canonical": mandi["district"],
            "state_canonical": mandi["state"],
            "lat": float(mandi["lat"]),
            "lon": float(mandi["lon"]),
        }
        lookup[clean_token(mandi["canonical_name"])] = meta
        for alias in mandi.get("aliases", []):
            lookup[clean_token(alias)] = meta
    return lookup, list(lookup.keys())


def parse_arrival_date(raw_date: Any) -> str | None:
    """Parse messy Agmarknet date strings into ISO YYYY-MM-DD."""
    if raw_date is None or (isinstance(raw_date, float) and pd.isna(raw_date)):
        return None
    text = str(raw_date).strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y", "%Y/%m/%d", "%d %b %Y", "%d %B %Y"):
        try:
            return datetime.strptime(text, fmt).date().isoformat()
        except ValueError:
            continue
    return None


def parse_numeric(value: Any) -> float | None:
    """Convert messy numeric strings (with commas, 'NR', 'NA', etc.) to float."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    text = str(value).strip().replace(",", "")
    if not text or text.upper() in {"NR", "NA", "N/A", "NULL", "NONE", "-"}:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _normalize_commodity(
    raw_name: Any,
    lookup: dict[str, str],
    keys: list[str],
) -> tuple[str, str]:
    tok = clean_token(raw_name)
    if not tok:
        return "", "missing"
    if tok in lookup:
        return lookup[tok], "exact_alias"
    matches = get_close_matches(tok, keys, n=1, cutoff=0.78)
    if matches:
        return lookup[matches[0]], "fuzzy"
    # Fallback to title-cased cleaned name
    return str(raw_name).strip().title(), "raw_fallback"


def _normalize_mandi(
    raw_market: Any,
    raw_state: Any,
    raw_district: Any,
    lookup: dict[str, dict[str, Any]],
    keys: list[str],
) -> tuple[dict[str, Any], str]:
    tok = clean_token(raw_market)
    if not tok:
        return {
            "market_canonical": "",
            "district_canonical": str(raw_district or "").strip().title(),
            "state_canonical": str(raw_state or "").strip().title(),
            "lat": None,
            "lon": None,
        }, "missing"
    if tok in lookup:
        return lookup[tok], "exact_alias"
    matches = get_close_matches(tok, keys, n=1, cutoff=0.80)
    if matches:
        return lookup[matches[0]], "fuzzy"
    return {
        "market_canonical": str(raw_market).strip().title(),
        "district_canonical": str(raw_district or "").strip().title(),
        "state_canonical": str(raw_state or "").strip().title(),
        "lat": None,
        "lon": None,
    }, "raw_fallback"


def normalize_raw_records(df_raw: pd.DataFrame) -> pd.DataFrame:
    """Standardize raw Agmarknet schema, spelling variants, dates, and numeric fields."""
    if df_raw.empty:
        return df_raw.copy()

    comm_lookup, comm_keys = build_commodity_lookup()
    mandi_lookup, mandi_keys = build_mandi_lookup()

    # Handle case variations in incoming API JSON keys
    col_map = {c.lower().strip(): c for c in df_raw.columns}

    def get_col(row: dict[str, Any], *names: str) -> Any:
        for name in names:
            if name in col_map:
                return row.get(col_map[name])
        return None

    normalized_rows: list[dict[str, Any]] = []
    for raw_row in df_raw.to_dict(orient="records"):
        raw_state = get_col(raw_row, "state")
        raw_district = get_col(raw_row, "district")
        raw_market = get_col(raw_row, "market", "mandi")
        raw_commodity = get_col(raw_row, "commodity", "crop")
        raw_variety = get_col(raw_row, "variety")
        raw_grade = get_col(raw_row, "grade")
        raw_date = get_col(raw_row, "arrival_date", "price_date", "date")
        raw_min = get_col(raw_row, "min_price", "min_x0020_price")
        raw_max = get_col(raw_row, "max_price", "max_x0020_price")
        raw_modal = get_col(raw_row, "modal_price", "modal_x0020_price")
        raw_arrivals = get_col(raw_row, "arrivals_tonnes", "arrivals")

        commodity_canon, comm_match = _normalize_commodity(raw_commodity, comm_lookup, comm_keys)
        mandi_meta, mandi_match = _normalize_mandi(
            raw_market, raw_state, raw_district, mandi_lookup, mandi_keys
        )
        parsed_date = parse_arrival_date(raw_date)
        state_canon = mandi_meta["state_canonical"] or str(raw_state or "").strip().title()

        normalized_rows.append(
            {
                # Canonical fields
                "state": state_canon,
                "state_slug": state_to_slug(state_canon) if state_canon else "",
                "district": mandi_meta["district_canonical"] or str(raw_district or "").strip().title(),
                "market_canonical": mandi_meta["market_canonical"],
                "commodity_canonical": commodity_canon,
                "variety": str(raw_variety or "FAQ").strip().title() or "FAQ",
                "grade": str(raw_grade or "FAQ").strip().upper() or "FAQ",
                "arrival_date": parsed_date,
                "min_price": parse_numeric(raw_min),
                "max_price": parse_numeric(raw_max),
                "modal_price": parse_numeric(raw_modal),
                "arrivals_tonnes": parse_numeric(raw_arrivals),
                "lat": mandi_meta["lat"],
                "lon": mandi_meta["lon"],
                # Lineage & normalization telemetry
                "raw_state": None if raw_state is None else str(raw_state),
                "raw_market": None if raw_market is None else str(raw_market),
                "raw_commodity": None if raw_commodity is None else str(raw_commodity),
                "raw_arrival_date": None if raw_date is None else str(raw_date),
                "raw_min_price": None if raw_min is None else str(raw_min),
                "raw_max_price": None if raw_max is None else str(raw_max),
                "raw_modal_price": None if raw_modal is None else str(raw_modal),
                "commodity_match_type": comm_match,
                "market_match_type": mandi_match,
                "source_file": raw_row.get("_source_file", ""),
            }
        )

    return pd.DataFrame(normalized_rows)
