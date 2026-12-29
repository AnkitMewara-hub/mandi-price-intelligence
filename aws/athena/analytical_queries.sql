-- 1. Sudden spikes & drops in last 7 days (partition-pruned: scans minimal bytes!)
SELECT
    arrival_date,
    market_canonical,
    commodity_canonical,
    modal_price,
    rolling_7d_avg,
    pct_vs_7d_avg,
    price_signal,
    rainfall_mm
FROM mandi_intel.curated_mandi_prices
WHERE state = 'uttar_pradesh'
  AND arrival_date >= date_format(date_add('day', -7, current_date), '%Y-%m-%d')
  AND price_signal IN ('SPIKE', 'DROP')
ORDER BY ABS(pct_vs_7d_avg) DESC
LIMIT 25;

-- 2. Best nearby mandi opportunities (highest INR/quintal gain)
SELECT
    arrival_date,
    market_canonical AS current_mandi,
    commodity_canonical,
    modal_price AS current_rate_inr,
    best_nearby_mandi,
    best_nearby_price,
    nearby_gain_inr,
    nearby_distance_km
FROM mandi_intel.curated_mandi_prices
WHERE state = 'uttar_pradesh'
  AND arrival_date = date_format(date_add('day', -1, current_date), '%Y-%m-%d')
  AND best_nearby_mandi IS NOT NULL
ORDER BY nearby_gain_inr DESC
LIMIT 30;

-- 3. Quarantine data quality breakdown by reason
SELECT
    dq_reason,
    COUNT(*) AS bad_record_count
FROM mandi_intel.quarantine_mandi_prices
CROSS JOIN UNNEST(split(dq_reasons, '|')) AS t(dq_reason)
WHERE state = 'uttar_pradesh'
  AND arrival_date >= '2026-10-01'
GROUP BY dq_reason
ORDER BY bad_record_count DESC;
