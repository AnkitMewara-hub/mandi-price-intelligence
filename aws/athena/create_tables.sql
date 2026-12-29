-- Athena External Tables using Partition Projection
-- Avoids Glue Crawler costs and manual MSCK REPAIR TABLE runs!
-- Replace <YOUR_BUCKET> with your S3 bucket name.

CREATE DATABASE IF NOT EXISTS mandi_intel;

CREATE EXTERNAL TABLE IF NOT EXISTS mandi_intel.curated_mandi_prices (
    record_id            STRING,
    state_name           STRING,
    district             STRING,
    market_canonical     STRING,
    commodity_canonical  STRING,
    variety              STRING,
    grade                STRING,
    min_price            DOUBLE,
    max_price            DOUBLE,
    modal_price          DOUBLE,
    arrivals_tonnes      DOUBLE,
    lat                  DOUBLE,
    lon                  DOUBLE,
    is_imputed           BOOLEAN,
    temp_max_c           DOUBLE,
    temp_min_c           DOUBLE,
    rainfall_mm          DOUBLE,
    humidity_pct         DOUBLE,
    weather_source       STRING,
    prev_modal_price     DOUBLE,
    dod_change_pct       DOUBLE,
    rolling_7d_avg       DOUBLE,
    rolling_30d_avg      DOUBLE,
    pct_vs_7d_avg        DOUBLE,
    price_signal         STRING,
    best_nearby_mandi    STRING,
    best_nearby_price    DOUBLE,
    nearby_gain_inr      DOUBLE,
    nearby_distance_km   DOUBLE,
    commodity_match_type STRING,
    market_match_type    STRING,
    raw_commodity        STRING,
    raw_market           STRING,
    source_file          STRING,
    pipeline_run_id      STRING
)
PARTITIONED BY (
    state         STRING,
    arrival_date  STRING
)
STORED AS PARQUET
LOCATION 's3://<YOUR_BUCKET>/curated/mandi_prices/'
TBLPROPERTIES (
    'parquet.compression' = 'SNAPPY',
    'projection.enabled' = 'true',
    'projection.state.type' = 'enum',
    'projection.state.values' = 'uttar_pradesh,maharashtra,punjab',
    'projection.arrival_date.type' = 'date',
    'projection.arrival_date.format' = 'yyyy-MM-dd',
    'projection.arrival_date.range' = '2025-01-01,NOW',
    'projection.arrival_date.interval' = '1',
    'projection.arrival_date.interval.unit' = 'DAYS',
    'storage.location.template' = 's3://<YOUR_BUCKET>/curated/mandi_prices/state=${state}/arrival_date=${arrival_date}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS mandi_intel.quarantine_mandi_prices (
    state_name           STRING,
    district             STRING,
    market_canonical     STRING,
    commodity_canonical  STRING,
    raw_state            STRING,
    raw_market           STRING,
    raw_commodity        STRING,
    raw_arrival_date     STRING,
    raw_min_price        STRING,
    raw_max_price        STRING,
    raw_modal_price      STRING,
    dq_reasons           STRING,
    source_file          STRING,
    pipeline_run_id      STRING
)
PARTITIONED BY (
    state         STRING,
    arrival_date  STRING
)
STORED AS PARQUET
LOCATION 's3://<YOUR_BUCKET>/quarantine/mandi_prices/'
TBLPROPERTIES (
    'parquet.compression' = 'SNAPPY',
    'projection.enabled' = 'true',
    'projection.state.type' = 'enum',
    'projection.state.values' = 'uttar_pradesh,maharashtra,punjab',
    'projection.arrival_date.type' = 'date',
    'projection.arrival_date.format' = 'yyyy-MM-dd',
    'projection.arrival_date.range' = '2025-01-01,NOW',
    'projection.arrival_date.interval' = '1',
    'projection.arrival_date.interval.unit' = 'DAYS',
    'storage.location.template' = 's3://<YOUR_BUCKET>/quarantine/mandi_prices/state=${state}/arrival_date=${arrival_date}/'
);
