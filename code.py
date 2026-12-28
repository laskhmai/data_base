%python

from pyspark.sql import functions as F

# Silver DEV destination
SILVER_SCHEMA = (
    "corporate_information_technology_staging_dev_000.cldcostop"
)

SILVER_TABLE = f"{SILVER_SCHEMA}.metrics_silver_test"

# Prepare aggregated data
final_silver_df = (
    silver_df
    .withColumn("_ingest_utc", F.current_timestamp())
)

# Create and populate Silver Delta table
(
    final_silver_df.write
    .format("delta")
    .mode("errorifexists")
    .saveAsTable(SILVER_TABLE)
)

print("Silver aggregation table created successfully")
print("Table name:", SILVER_TABLE)

# Read saved results
saved_df = spark.table(SILVER_TABLE)

print("Total aggregated records:", saved_df.count())

# Service-wise summary
display(
    saved_df
    .groupBy("service_type")
    .agg(
        F.count("*").alias("total_records"),
        F.countDistinct("resource_id").alias("resources"),
        F.countDistinct("metric_name").alias("metrics"),
        F.countDistinct("metric_date").alias("total_days"),
        F.min("metric_date").alias("start_date"),
        F.max("metric_date").alias("end_date")
    )
)

# Display sample aggregated records
display(
    saved_df
    .select(
        "service_type",
        "metric_name",
        "aggregation",
        "granularity_iso",
        "silver_granularity",
        "hour_start",
        "avg_value",
        "max_value",
        "p95_value",
        "count_value",
        "sum_value"
    )
    .limit(50)
)
