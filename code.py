%python

# Cell 4 - PostgreSQL 30 Days Validation
# Read-only operation

from pyspark.sql import functions as F

# Step 1 - Set Unity Catalog

spark.sql(
    "USE CATALOG corporate_information_technology_raw_dev_000"
)

CAT = "corporate_information_technology_raw_dev_000.cldcostop"

BACKFILL_START = "2026-11-23"
BACKFILL_END = "2026-12-22"


# Step 2 - Read test metrics table

metrics_df = spark.table(f"{CAT}.metrics_2")


# Step 3 - Automatically retrieve PostgreSQL resource ID

pg_resources = (
    metrics_df
    .filter(
        F.lower("resource_id").endswith(
            "/microsoft.dbforpostgresql/flexibleservers/hithumtrans-dev"
        )
    )
    .select(
        F.lower("resource_id").alias("resource_id")
    )
    .distinct()
    .collect()
)

assert len(pg_resources) == 1, (
    "Expected exactly one matching PostgreSQL resource"
)

PG_RID = pg_resources[0]["resource_id"]

print("Selected PostgreSQL:", PG_RID.split("/")[-1])


# Step 4 - Filter 30 days of PostgreSQL data

pg_validation = (
    metrics_df
    .filter(
        F.lower("resource_id") == PG_RID
    )
    .filter(
        F.col("_metric_date").between(
            BACKFILL_START,
            BACKFILL_END
        )
    )
)


# Step 5 - Overall summary

print("========== POSTGRESQL SUMMARY ==========")

display(
    pg_validation.agg(
        F.count("*").alias("total_records"),

        F.countDistinct(
            F.lower("resource_id")
        ).alias("resources"),

        F.countDistinct(
            "metric_name"
        ).alias("metrics"),

        F.countDistinct(
            "config_id"
        ).alias("configurations"),

        F.countDistinct(
            "_metric_date"
        ).alias("total_days"),

        F.min("_metric_date").alias("first_date"),

        F.max("_metric_date").alias("last_date")
    )
)


# Step 6 - Metric-level validation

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
        F.when(
            F.col("granularity_iso") == "PT5M", 8640
        )
        .when(
            F.col("granularity_iso") == "PT30M", 1440
        )
        .when(
            F.col("granularity_iso") == "PT1H", 720
        )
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
    .orderBy(
        "metric_name",
        "aggregation"
    )
)

display(metric_summary)


# Step 7 - Daily coverage validation

daily_summary = (
    pg_validation
    .groupBy("_metric_date")
    .agg(
        F.count("*").alias("total_records"),

        F.countDistinct(
            "metric_name"
        ).alias("unique_metrics"),

        F.countDistinct(
            "config_id"
        ).alias("configurations")
    )
    .withColumn(
        "expected_records",
        F.lit(4440)
    )
    .withColumn(
        "validation_status",
        F.when(
            (F.col("total_records") == 4440) &
            (F.col("configurations") == 19) &
            (F.col("unique_metrics") == 14),
            "PASS"
        ).otherwise("REVIEW")
    )
    .orderBy("_metric_date")
)

display(daily_summary)


# Step 8 - Duplicate validation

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

duplicate_count = duplicates.count()


# Step 9 - Null validation

null_count = (
    pg_validation
    .filter(F.col("metric_value").isNull())
    .count()
)


# Step 10 - Final validation summary

total_records = pg_validation.count()

passed = (
    metric_summary
    .filter(F.col("validation_status") == "PASS")
    .count()
)

review = (
    metric_summary
    .filter(F.col("validation_status") == "REVIEW")
    .count()
)

passed_days = (
    daily_summary
    .filter(F.col("validation_status") == "PASS")
    .count()
)

print("\n========== FINAL VALIDATION ==========")

print("Backfill start:", BACKFILL_START)
print("Backfill end:", BACKFILL_END)
print("Total records:", total_records)
print("Expected records:", 133200)
print("Duplicate groups:", duplicate_count)
print("Null values:", null_count)
print("Passed configurations:", passed)
print("Review configurations:", review)
print("Passed days:", passed_days)

if (
    total_records == 133200
    and duplicate_count == 0
    and null_count == 0
    and passed == 19
    and review == 0
    and passed_days == 30
):
    print("RESULT: VALIDATION PASSED")

else:
    print("RESULT: REVIEW REQUIRED")