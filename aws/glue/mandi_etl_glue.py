"""AWS Glue (PySpark) ETL job equivalent of the local Pandas pipeline.

Cost tip: Keep Glue disabled during early single-state dev (use local Pandas/DuckDB).
Enable this job once you scale to multiple states / large historical backfills.

Job parameters:
  --S3_BUCKET       Target lakehouse bucket
  --STATE_SLUG      Optional state filter (e.g., uttar_pradesh)
  --START_DATE      YYYY-MM-DD (inclusive)
  --END_DATE        YYYY-MM-DD (inclusive)
  --RUN_ID          Unique execution id
"""

import sys
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import Window
from pyspark.sql import functions as F


def main() -> None:
    args = getResolvedOptions(sys.argv, ["S3_BUCKET", "START_DATE", "END_DATE", "RUN_ID"])
    bucket = args["S3_BUCKET"]
    start_date = args["START_DATE"]
    end_date = args["END_DATE"]
    run_id = args["RUN_ID"]

    sc = SparkContext()
    glue_ctx = GlueContext(sc)
    spark = glue_ctx.spark_session

    # Crucial for idempotent backfills: overwrite ONLY partitions present in output
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    spark.conf.set("spark.sql.parquet.compression.codec", "snappy")

    raw_path = f"s3://{bucket}/raw/agmarknet/*/*"
    raw_df = spark.read.option("multiline", "true").json(raw_path)

    # Explode records array from raw envelope JSON
    exploded = raw_df.select(
        F.col("state").alias("envelope_state"),
        F.col("arrival_date").alias("envelope_date"),
        F.explode("records").alias("r"),
    ).select("envelope_state", "envelope_date", "r.*")

    # Normalize strings, dates, and numeric fields
    cleaned = (
        exploded.withColumn("state_clean", F.initcap(F.trim(F.coalesce(F.col("state"), F.col("envelope_state")))))
        .withColumn("state_slug", F.lower(F.regexp_replace(F.col("state_clean"), r"\s+", "_")))
        .withColumn("market_canonical", F.initcap(F.trim(F.col("market"))))
        .withColumn("commodity_canonical", F.initcap(F.trim(F.col("commodity"))))
        .withColumn(
            "arrival_date_iso",
            F.coalesce(
                F.to_date(F.trim(F.col("arrival_date")), "dd/MM/yyyy"),
                F.to_date(F.trim(F.col("arrival_date")), "yyyy-MM-dd"),
                F.to_date(F.trim(F.col("arrival_date")), "dd-MM-yyyy"),
                F.to_date(F.col("envelope_date"), "yyyy-MM-dd"),
            ),
        )
        .withColumn("min_price_num", F.regexp_replace(F.col("min_price"), ",", "").cast("double"))
        .withColumn("max_price_num", F.regexp_replace(F.col("max_price"), ",", "").cast("double"))
        .withColumn("modal_price_num", F.regexp_replace(F.col("modal_price"), ",", "").cast("double"))
        .withColumn("arrivals_tonnes", F.col("arrivals_tonnes").cast("double"))
        .filter(
            (F.col("arrival_date_iso") >= F.lit(start_date))
            & (F.col("arrival_date_iso") <= F.lit(end_date))
        )
    )

    # Compute per-commodity median for outlier detection
    medians = (
        cleaned.filter(F.col("modal_price_num") > 0)
        .groupBy("commodity_canonical")
        .agg(F.expr("percentile_approx(modal_price_num, 0.5)").alias("commodity_median"))
    )
    checked = cleaned.join(medians, on="commodity_canonical", how="left")

    # Build DQ failure reason array
    dq_reasons = F.array_remove(
        F.array(
            F.when(
                F.col("state_clean").isNull() | F.col("market_canonical").isNull() | F.col("commodity_canonical").isNull(),
                F.lit("MISSING_REQUIRED_FIELD"),
            ),
            F.when(F.col("arrival_date_iso").isNull(), F.lit("INVALID_DATE")),
            F.when(
                F.col("min_price_num").isNull() | F.col("max_price_num").isNull() | F.col("modal_price_num").isNull(),
                F.lit("NON_NUMERIC_PRICE"),
            ),
            F.when(
                (F.col("min_price_num") <= 0) | (F.col("max_price_num") <= 0) | (F.col("modal_price_num") <= 0),
                F.lit("NON_POSITIVE_PRICE"),
            ),
            F.when(F.col("min_price_num") > F.col("max_price_num"), F.lit("MIN_GT_MAX")),
            F.when(
                (F.col("commodity_median").isNotNull()) & (F.col("modal_price_num") > F.col("commodity_median") * 4.0),
                F.lit("OUTLIER_SPIKE_HIGH"),
            ),
            F.when(
                (F.col("commodity_median").isNotNull()) & (F.col("modal_price_num") < F.col("commodity_median") * 0.25),
                F.lit("OUTLIER_DROP_LOW"),
            ),
        ),
        None,
    )

    tagged = checked.withColumn("dq_reasons", F.concat_ws("|", dq_reasons)).withColumn(
        "arrival_date_str", F.date_format(F.col("arrival_date_iso"), "yyyy-MM-dd")
    )

    # Quarantine invalid records (keep state_name inside Parquet; state/arrival_date in Hive path)
    quarantine_df = (
        tagged.filter(F.col("dq_reasons") != "")
        .withColumn("state_name", F.col("state_clean"))
        .withColumn("pipeline_run_id", F.lit(run_id))
        .withColumn("state", F.col("state_slug"))
        .withColumn("arrival_date", F.col("arrival_date_str"))
    )
    (
        quarantine_df.write.mode("overwrite")
        .partitionBy("state", "arrival_date")
        .parquet(f"s3://{bucket}/quarantine/mandi_prices/")
    )

    # Deduplicate valid records on natural composite key
    valid_df = tagged.filter(F.col("dq_reasons") == "").withColumn(
        "record_id",
        F.substring(
            F.sha2(
                F.lower(
                    F.concat_ws(
                        "|",
                        F.col("state_slug"),
                        F.col("market_canonical"),
                        F.col("commodity_canonical"),
                        F.col("arrival_date_str"),
                    )
                ),
                256,
            ),
            1,
            24,
        ),
    )

    dedup_win = Window.partitionBy("record_id").orderBy(F.col("arrivals_tonnes").desc_nulls_last())
    deduped = valid_df.withColumn("_rn", F.row_number().over(dedup_win)).filter(F.col("_rn") == 1).drop("_rn")

    # Compute 7-day rolling average & spike/drop signals
    ts_win = Window.partitionBy("state_slug", "market_canonical", "commodity_canonical").orderBy("arrival_date_str")
    roll_7_win = ts_win.rowsBetween(-7, -1)

    curated_df = (
        deduped.withColumn("rolling_7d_avg", F.round(F.avg("modal_price_num").over(roll_7_win), 2))
        .withColumn(
            "pct_vs_7d_avg",
            F.round(((F.col("modal_price_num") - F.col("rolling_7d_avg")) / F.col("rolling_7d_avg")) * 100.0, 2),
        )
        .withColumn(
            "price_signal",
            F.when(F.col("pct_vs_7d_avg") >= 15.0, F.lit("SPIKE"))
            .when(F.col("pct_vs_7d_avg") <= -15.0, F.lit("DROP"))
            .otherwise(F.lit("NORMAL")),
        )
        .withColumn("pipeline_run_id", F.lit(run_id))
        .withColumn("state", F.col("state_slug"))
        .withColumn("arrival_date", F.col("arrival_date_str"))
        .select(
            "record_id",
            "district",
            "market_canonical",
            "commodity_canonical",
            F.col("min_price_num").alias("min_price"),
            F.col("max_price_num").alias("max_price"),
            F.col("modal_price_num").alias("modal_price"),
            "arrivals_tonnes",
            "rolling_7d_avg",
            "pct_vs_7d_avg",
            "price_signal",
            "pipeline_run_id",
            "state",
            "arrival_date",
        )
    )

    (
        curated_df.write.mode("overwrite")
        .partitionBy("state", "arrival_date")
        .parquet(f"s3://{bucket}/curated/mandi_prices/")
    )


if __name__ == "__main__":
    main()
