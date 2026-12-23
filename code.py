# Cell 4 - PostgreSQL 30-day validation
# Read-only operation

from pyspark.sql import functions as F

# Select Unity Catalog
spark.sql(
    "USE CATALOG corporate_information_technology_raw_dev_000"
)

CAT = "corporate_information_technology_raw_dev_000.cldcostop"

# Read test metrics table

pg_validation = (
    spark.table(f"{CAT}.metrics_2")
    .filter(
        F.lower("resource_id") == PG_RID.lower()
    )
    .filter(
        F.col("_metric_date").between(
            "2026-11-23",
            "2026-12-22"
        )
    )
)

# Step 1 - Overall summary

print("========== POSTGRESQL SUMMARY ==========")

display(
    pg_validation.agg(
        F.count("*").alias("total_records"),
        F.countDistinct("resource_id").alias("resources"),
        F.countDistinct("metric_name").alias("metrics"),
        F.countDistinct("config_id").alias("configurations"),
        F.countDistinct("_metric_date").alias("total_days"),
        F.min("_metric_date").alias("first_date"),
        F.max("_metric_date").alias("last_date")
    )
)

# Step 2 - Metric-level validation

metric_summary = (
    pg_validation
    .groupBy(
        "metric_name",
        "aggregation",
        "granularity_iso"
    )
    .agg(
        F.count("*").alias("actual_records"),

        F.countDistinct(
            "metric_timestamp"
        ).alias("unique_timestamps"),

        F.countDistinct(
            "_metric_date"
        ).alias("available_days"),

        F.sum(
            F.when(
                F.col("metric_value").isNull(), 1
            ).otherwise(0)
        ).alias("null_values")
    )
    .withColumn(
        "expected_records",
        F.when(F.col("granularity_iso") == "PT5M", 8640)
         .when(F.col("granularity_iso") == "PT30M", 1440)
         .when(F.col("granularity_iso") == "PT1H", 720)
    )
    .withColumn(
        "validation_status",
        F.when(
            (F.col("actual_records") == F.col("expected_records")) &
            (F.col("unique_timestamps") == F.col("actual_records")) &
            (F.col("available_days") == 30) &
            (F.col("null_values") == 0),
            "PASS"
        ).otherwise("REVIEW")
    )
    .orderBy("metric_name", "aggregation")
)

display(metric_summary)

# Step 3 - Duplicate validation

duplicates = (
    pg_validation
    .groupBy(
        F.lower("resource_id"),
        "metric_name",
        "aggregation",
        "granularity_iso",
        "metric_timestamp"
    )
    .count()
    .filter(F.col("count") > 1)
)

# Step 4 - Final results

total_records = pg_validation.count()

duplicate_count = duplicates.count()

null_count = pg_validation.filter(
    F.col("metric_value").isNull()
).count()

passed = metric_summary.filter(
    F.col("validation_status") == "PASS"
).count()

review = metric_summary.filter(
    F.col("validation_status") == "REVIEW"
).count()

print("\n========== FINAL VALIDATION ==========")

print("Total records:", total_records)
print("Expected records:", 133200)
print("Duplicate groups:", duplicate_count)
print("Null values:", null_count)
print("Passed configurations:", passed)
print("Review configurations:", review)

if (
    total_records == 133200
    and duplicate_count == 0
    and null_count == 0
    and passed == 19
    and review == 0
):
    print("RESULT: VALIDATION PASSED")
else:
    print("RESULT: REVIEW REQUIRED")