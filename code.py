%python

from pyspark.sql import functions as F

# Use UTC for hourly calculations
spark.conf.set("spark.sql.session.timeZone", "UTC")

# Read Bronze test data
bronze_df = (
    spark.table(f"{SCHEMA}.metrics_2")
    .filter(
        F.col("_metric_date").between(
            "2026-11-23", "2026-12-22"
        )
    )
    .withColumn(
        "resource_type",
        F.lower("resource_type")
    )
    .withColumn(
        "resource_id",
        F.lower("resource_id")
    )
    .withColumn(
        "hour_start",
        F.date_trunc(
            "hour",
            F.to_timestamp("metric_timestamp")
        )
    )
    .withColumn(
        "metric_value",
        F.col("metric_value").cast("double")
    )
)

# Read Silver aggregation settings
settings_df = (
    silver_config_df
    .select(
        "service_type",
        F.lower("resource_type").alias("resource_type"),
        "metric_name",
        "aggregation",
        "granularity_iso",
        "unit",
        "silver_aggregations"
    )
    .filter(F.col("silver_aggregations").isNotNull())
    .withColumn(
        "functions",
        F.split(
            F.upper(F.col("silver_aggregations")),
            r"\s*,\s*"
        )
    )
)

# Map Bronze data with configuration
mapped_df = (
    bronze_df.select(
        "resource_id",
        "resource_type",
        "metric_name",
        "aggregation",
        "granularity_iso",
        "hour_start",
        "metric_value"
    )
    .join(
        F.broadcast(settings_df),
        [
            "resource_type",
            "metric_name",
            "aggregation",
            "granularity_iso"
        ],
        "inner"
    )
)

# Supported aggregation functions
aggregation_functions = {
    "MAX": F.max("metric_value"),
    "MIN": F.min("metric_value"),
    "AVG": F.avg("metric_value"),
    "SUM": F.sum("metric_value"),
    "COUNT": F.count("metric_value"),
    "P95": F.expr("percentile(metric_value, 0.95)")
}

# Read configured functions dynamically
required_functions = [
    row["function_name"]
    for row in (
        settings_df
        .select(
            F.explode("functions").alias("function_name")
        )
        .distinct()
        .collect()
    )
]

# Build dynamic aggregation expressions
agg_expressions = [
    aggregation_functions[fn].alias(fn.lower() + "_value")
    for fn in sorted(required_functions)
]

# Calculate hourly aggregations
silver_df = (
    mapped_df
    .groupBy(
        "resource_id",
        "resource_type",
        "service_type",
        "metric_name",
        "aggregation",
        "granularity_iso",
        "unit",
        "hour_start",
        "functions"
    )
    .agg(*agg_expressions)
)

# Keep only configured aggregation results
for fn in required_functions:

    column_name = fn.lower() + "_value"

    silver_df = silver_df.withColumn(
        column_name,
        F.when(
            F.array_contains(F.col("functions"), fn),
            F.col(column_name)
        )
    )

# Final Silver output
silver_df = (
    silver_df
    .withColumn(
        "silver_granularity",
        F.lit("PT1H")
    )
    .withColumn(
        "metric_date",
        F.to_date("hour_start")
    )
    .withColumn(
        "silver_aggregations",
        F.concat_ws(",", "functions")
    )
    .drop("functions")
)

print("Configured functions:", required_functions)

# Display sample output
display(
    silver_df
    .orderBy(
        "service_type",
        "metric_name",
        "aggregation",
        "hour_start"
    )
    .limit(100)
)
