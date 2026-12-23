from pyspark.sql import functions as F

pg_metrics = (
    spark.table(f"{CAT}.metrics")
    .filter(
        F.lower("resource_id").contains(
            "/providers/microsoft.dbforpostgresql/flexibleservers/"
        )
    )
    .groupBy(
        "metric_name",
        "aggregation",
        "granularity_iso"
    )
    .agg(
        F.count("*").alias("total_records"),
        F.countDistinct("resource_id").alias("server_count"),
        F.min("_metric_date").alias("first_date"),
        F.max("_metric_date").alias("last_date")
    )
    .orderBy("metric_name")
)

display(pg_metrics)