from __future__ import annotations

import hashlib

import pandas as pd


def compute_record_id(row: dict[str, str]) -> str:
    """Deterministic SHA-256 hash of canonical natural business key."""
    key_str = "|".join(
        [
            str(row.get("state_slug", "")),
            str(row.get("market_canonical", "")),
            str(row.get("commodity_canonical", "")),
            str(row.get("arrival_date", "")),
        ]
    ).lower()
    return hashlib.sha256(key_str.encode("utf-8")).hexdigest()[:24]


def deduplicate_records(df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """Deduplicate canonical mandi price rows idempotently.

    Natural grain: (state_slug, market_canonical, commodity_canonical, arrival_date).
    Tie-breaker prefers exact alias matches, non-null arrivals, and deterministic modal median.
    """
    if df.empty:
        return df.copy(), 0

    work = df.copy()
    work["record_id"] = [
        compute_record_id(r)
        for r in work[["state_slug", "market_canonical", "commodity_canonical", "arrival_date"]].to_dict(
            orient="records"
        )
    ]

    before_count = len(work)

    # Prefer rows with stronger match quality and non-null arrivals_tonnes
    match_rank = {"exact_alias": 3, "fuzzy": 2, "raw_fallback": 1, "missing": 0}
    work["_match_score"] = (
        work["commodity_match_type"].map(match_rank).fillna(0)
        + work["market_match_type"].map(match_rank).fillna(0)
    )
    work["_has_arrivals"] = work["arrivals_tonnes"].notna().astype(int)

    work = work.sort_values(
        by=["record_id", "_match_score", "_has_arrivals", "source_file"],
        ascending=[True, False, False, False],
    )
    deduped = work.drop_duplicates(subset=["record_id"], keep="first").drop(
        columns=["_match_score", "_has_arrivals"]
    )
    deduped = deduped.reset_index(drop=True)

    dropped_count = before_count - len(deduped)
    return deduped, dropped_count
