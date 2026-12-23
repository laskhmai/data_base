# Cell 18 - Investigate VM partial backfill

from pyspark.sql import functions as F

CAT = "corporate_information_technology_raw_dev_000.cldcostop"

# Step 1 - Read test pipeline logs

log_df = spark.table(
    f"{CAT}.pipeline_run_log_metrics_test"
)

print("Pipeline log schema")
log_df.printSchema()

# Step 2 - Inspect current execution logs

VM_RUN_ID = "bb68815b"

if "run_id" in log_df.columns:

    vm_logs = log_df.filter(
        F.col("run_id") == VM_RUN_ID
    )

    print("Matching log records:", vm_logs.count())

    display(vm_logs)

    if "status" in vm_logs.columns:

        display(
            vm_logs.groupBy("status")
            .count()
        )

        display(
            vm_logs.filter(
                F.lower("status") == "partial"
            ).limit(20)
        )

else:
    print("Available log columns:", log_df.columns)
    display(log_df.limit(10))

# Step 3 - Read VM data from test table

vm_data = (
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

print("Total VM records:", vm_data.count())

# Step 4 - Check historical coverage

display(
    vm_data.groupBy(
        "metric_name",
        "aggregation",
        "granularity_iso"
    )
    .agg(
        F.count("*").alias("total_records"),
        F.countDistinct("_metric_date").alias("days_available"),
        F.min("_metric_date").alias("first_date"),
        F.max("_metric_date").alias("last_date")
    )
    .orderBy("metric_name", "aggregation")
)

# Step 5 - Generate all 30 expected dates

expected_dates = spark.sql("""
    SELECT explode(
        sequence(
            DATE '2026-11-23',
            DATE '2026-12-22',
            INTERVAL 1 DAY
        )
    ) AS metric_date
""")

# Step 6 - Calculate actual daily records

daily_records = (
    vm_data
    .withColumn(
        "metric_date",
        F.to_date("_metric_date")
    )
    .groupBy("metric_date")
    .agg(
        F.count("*").alias("actual_records"),
        F.countDistinct("config_id").alias("configurations")
    )
)

# Step 7 - Identify missing and partial dates

coverage = (
    expected_dates
    .join(daily_records, "metric_date", "left")
    .fillna(0, subset=["actual_records", "configurations"])
    .withColumn("expected_records", F.lit(1152))
    .withColumn(
        "coverage_status",
        F.when(
            F.col("actual_records") == 0,
            "MISSING"
        )
        .when(
            (F.col("actual_records") == 1152) &
            (F.col("configurations") == 4),
            "COMPLETE"
        )
        .otherwise("REVIEW")
    )
    .orderBy("metric_date")
)

display(coverage)

display(
    coverage.groupBy("coverage_status")
    .count()
)

print("Diagnostic completed")