# Cell 11 - Combined Bronze data validation

from pyspark.sql import functions as F

# Read only our test metrics table
test_df = spark.table(f"{CAT}.metrics_2")

# Select the two tested resources and their CPU metrics
validation_df = (
    test_df
    .filter(
        (
            (F.lower("resource_id") == RID.lower()) &
            (F.lower("metric_name") == "percentage cpu")
        ) |
        (
            (F.lower("resource_id") == PG_RID.lower()) &
            (F.lower("metric_name") == "cpu_percent")
        )
    )
    .filter(
        F.col("_metric_date").between(
            "2026-12-20", "2026-12-22"
        )
    )
)

# Combined record count
print("Total records:", validation_df.count())

# Service-level summary
display(
    validation_df.groupBy("metric_name")
    .agg(
        F.count("*").alias("total_records"),
        F.countDistinct("_metric_date").alias("total_days"),
        F.countDistinct("aggregation").alias("aggregations")
    )
)

# Daily data quality validation
daily_summary = (
    validation_df.groupBy(
        "_metric_date",
        "metric_name",
        "aggregation",
        "granularity_iso"
    )
    .agg(
        F.count("*").alias("total_records"),
        F.countDistinct("metric_timestamp")
          .alias("unique_timestamps"),
        F.count(
            F.when(F.col("metric_value").isNull(), 1)
        ).alias("null_values"),
        F.min("metric_value").alias("min_value"),
        F.max("metric_value").alias("max_value")
    )
    .orderBy("metric_name", "_metric_date", "aggregation")
)

display(daily_summary)

# Duplicate validation
duplicate_df = (
    validation_df.groupBy(
        F.lower("resource_id").alias("rid"),
        "metric_name",
        "aggregation",
        "granularity_iso",
        "metric_timestamp"
    )
    .count()
    .filter(F.col("count") > 1)
)

print("Duplicate groups:", duplicate_df.count())