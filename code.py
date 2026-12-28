%python

from pyspark.sql import functions as F

SCHEMA = "corporate_information_technology_raw_dev_000.cldcostop"

silver_config_df = (
    spark.table(f"{SCHEMA}.metrics_config")
    .filter(
        F.col("is_active") &
        F.col("silver_aggregations").isNotNull() &
        (F.trim(F.col("silver_aggregations")) != "")
    )
)

display(
    silver_config_df.select(
        "service_type",
        "metric_name",
        "aggregation",
        "granularity_iso",
        "silver_aggregations"
    )
)
