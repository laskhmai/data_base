from pyspark.sql import functions as F

df = (
    spark.table(f"{CAT}.metrics_2")
    .filter(F.lower("resource_id") == RID.lower())
    .filter(F.lower("metric_name") == "percentage cpu")
    .filter(F.col("_metric_date").between(
        "2026-12-20", "2026-12-22"
    ))
)

print("Total records:", df.count())

display(
    df.groupBy(
        "_metric_date",
        "metric_name",
        "aggregation",
        "granularity_iso"
    ).agg(
        F.count("*").alias("total_records"),
        F.countDistinct("metric_timestamp").alias("unique_timestamps"),
        F.count(
            F.when(F.col("metric_value").isNull(), 1)
        ).alias("null_values"),
        F.min("metric_value").alias("minimum_value"),
        F.max("metric_value").alias("maximum_value")
    ).orderBy("_metric_date", "aggregation")
)

duplicates = (
    df.groupBy(
        "resource_id",
        "metric_name",
        "aggregation",
        "granularity_iso",
        "metric_timestamp"
    )
    .count()
    .filter(F.col("count") > 1)
)

print("Duplicate groups:", duplicates.count())

display(df.limit(10))