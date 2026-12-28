# Round aggregated values to 3 decimal places
for column in [
    "avg_value",
    "max_value",
    "min_value",
    "p95_value",
    "sum_value"
]:
    if column in silver_df.columns:
        silver_df = silver_df.withColumn(
            column,
            F.round(F.col(column), 3).cast("decimal(38,3)")
        )
