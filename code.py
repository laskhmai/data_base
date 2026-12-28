display(
    silver_df
    .filter(F.col("aggregation") == "Average")
    .select(
        "metric_name",
        "aggregation",
        "hour_start",
        "avg_value",
        "p95_value"
    )
    .limit(20)
)
