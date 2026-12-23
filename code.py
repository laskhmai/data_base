# Cell 15 - Complete VM and PostgreSQL validation

from pyspark.sql import functions as F

CAT = "corporate_information_technology_raw_dev_000.cldcostop"

# Step 1 - Read test metrics table
all_metrics_df = (
    spark.table(f"{CAT}.metrics_2")
    .filter(
        F.lower("resource_id").isin(
            VERIFIED_RID.lower(),
            PG_RID.lower()
        )
    )
    .filter(
        F.col("_metric_date").between(
            "2026-12-20", "2026-12-22"
        )
    )
    .withColumn(
        "service",
        F.when(
            F.lower("resource_id") == VERIFIED_RID.lower(),
            "VM"
        ).otherwise("PostgreSQL")
    )
)

# Step 2 - Total record count
print("Total records:", all_metrics_df.count())

# Step 3 - Service-level summary
service_summary = (
    all_metrics_df.groupBy("service")
    .agg(
        F.count("*").alias("total_records"),
        F.countDistinct("metric_name").alias("unique_metrics"),
        F.countDistinct("config_id").alias("configurations"),
        F.countDistinct("_metric_date").alias("total_days"),
        F.min("_metric_date").alias("first_date"),
        F.max("_metric_date").alias("last_date")
    )
)

display(service_summary)

# Step 4 - Granularity-level summary
granularity_summary = (
    all_metrics_df.groupBy(
        "service",
        "granularity_iso"
    )
    .agg(
        F.count("*").alias("total_records"),
        F.countDistinct("config_id").alias("configurations")
    )
    .orderBy("service", "granularity_iso")
)

display(granularity_summary)

# Step 5 - Build expected configuration and date combinations
expected_configs = (
    spark.table(f"{CAT}.metrics_config")
    .filter(F.lower("source_cloud") == "azure")
    .filter(F.lower("service_type").isin("vm", "postgresql"))
    .filter(F.col("is_active") == True)
    .select(
        F.when(
            F.lower("service_type") == "vm", "VM"
        ).otherwise("PostgreSQL").alias("service"),
        "config_id",
        "metric_name",
        "aggregation",
        "granularity_iso"
    )
)

dates_df = spark.sql("""
    SELECT CAST(explode_date AS STRING) AS _metric_date
    FROM (
        SELECT explode(
            sequence(DATE '2026-12-20', DATE '2026-12-22')
        ) AS explode_date
    )
""")

expected_df = (
    expected_configs.crossJoin(dates_df)
    .withColumn(
        "expected_records",
        F.when(F.col("granularity_iso") == "PT5M", 288)
         .when(F.col("granularity_iso") == "PT30M", 48)
         .when(F.col("granularity_iso") == "PT1H", 24)
    )
)

# Step 6 - Actual data quality checks
keys = [
    "service",
    "config_id",
    "metric_name",
    "aggregation",
    "granularity_iso",
    "_metric_date"
]

actual_df = (
    all_metrics_df.groupBy(*keys)
    .agg(
        F.count("*").alias("actual_records"),
        F.countDistinct("metric_timestamp")
         .alias("unique_timestamps"),
        F.count(
            F.when(F.col("metric_value").isNull(), 1)
        ).alias("null_values")
    )
)

# Step 7 - Compare expected and actual records
quality_df = (
    expected_df.join(actual_df, keys, "full")
    .withColumn(
        "validation_status",
        F.when(
            F.col("actual_records").isNull(), "MISSING"
        )
        .when(
            F.col("expected_records").isNull(), "REVIEW"
        )
        .when(
            (F.col("actual_records") == F.col("expected_records")) &
            (F.col("unique_timestamps") == F.col("expected_records")) &
            (F.col("null_values") == 0),
            "PASS"
        )
        .otherwise("REVIEW")
    )
)

display(
    quality_df.groupBy("service", "validation_status")
    .count()
)

# Show only missing or unexpected results
display(
    quality_df.filter(
        F.col("validation_status") != "PASS"
    )
)

# Step 8 - Duplicate validation
duplicates_df = (
    all_metrics_df.groupBy(
        F.lower("resource_id").alias("rid"),
        "metric_name",
        "aggregation",
        "granularity_iso",
        "metric_timestamp"
    )
    .count()
    .filter(F.col("count") > 1)
)

print("Duplicate groups:", duplicates_df.count())

print(
    "Total null metric values:",
    all_metrics_df.filter(
        F.col("metric_value").isNull()
    ).count()
)

print("Validation completed")