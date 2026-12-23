# Cell 19 - VM historical availability and duplicate validation

from pyspark.sql import functions as F

CAT = "corporate_information_technology_raw_dev_000.cldcostop"

# Step 1 - Read selected VM test data

vm_history = (
    spark.table(f"{CAT}.metrics_2")
    .filter(
        F.lower("resource_id") == VERIFIED_RID.lower()
    )
    .filter(
        F.col("_metric_date").between(
            "2026-11-23",
            "2026-12-22"
        )
    )
)

# Step 2 - Identify first and last metric timestamps

print("Selected VM:", VERIFIED_RID.split("/")[-1])

display(
    vm_history.groupBy(
        "metric_name",
        "aggregation",
        "granularity_iso"
    )
    .agg(
        F.min("metric_timestamp").alias("first_timestamp"),
        F.max("metric_timestamp").alias("last_timestamp"),
        F.count("*").alias("total_records"),
        F.countDistinct("metric_timestamp").alias(
            "unique_timestamps"
        ),
        F.sum(
            F.when(F.col("metric_value").isNull(), 1)
            .otherwise(0)
        ).alias("null_values")
    )
    .orderBy("metric_name", "aggregation")
)

# Step 3 - Inspect December 17 records

display(
    vm_history
    .filter(F.col("_metric_date") == "2026-12-17")
    .select(
        "_metric_date",
        "metric_timestamp",
        "metric_name",
        "aggregation",
        "metric_value"
    )
    .orderBy("metric_timestamp", "metric_name")
)

# Step 4 - Verify duplicate records

duplicate_check = (
    vm_history
    .withColumn(
        "normalized_resource_id",
        F.lower("resource_id")
    )
    .groupBy(
        "normalized_resource_id",
        "metric_name",
        "aggregation",
        "granularity_iso",
        "metric_timestamp"
    )
    .count()
    .filter(F.col("count") > 1)
)

print("Total VM records:", vm_history.count())
print("Duplicate groups:", duplicate_check.count())

print(
    "Null metric values:",
    vm_history.filter(
        F.col("metric_value").isNull()
    ).count()
)

# Step 5 - Analyze all partial error messages

partial_logs = (
    spark.table(
        f"{CAT}.pipeline_run_log_metrics_test"
    )
    .filter(F.col("run_id") == "bb68815b")
    .filter(F.lower("status") == "partial")
)

display(
    partial_logs
    .groupBy("error_message")
    .count()
    .orderBy(F.desc("count"))
)

# Step 6 - Compare against original Bronze metrics

original_vm = (
    spark.table(f"{CAT}.metrics")
    .filter(
        F.lower("resource_id") == VERIFIED_RID.lower()
    )
    .filter(
        F.col("_metric_date").between(
            "2026-11-23",
            "2026-12-22"
        )
    )
)

print("Original Bronze table historical coverage")

display(
    original_vm.groupBy(
        "metric_name",
        "aggregation"
    )
    .agg(
        F.min("_metric_date").alias("first_date"),
        F.max("_metric_date").alias("last_date"),
        F.countDistinct("_metric_date").alias(
            "available_days"
        ),
        F.count("*").alias("total_records")
    )
)

print("Read-only validation completed")