%python

from pyspark.sql import functions as F

SCHEMA = "corporate_information_technology_raw_dev_000.cldcostop"

# Read existing configuration
config_df = spark.table(f"{SCHEMA}.metrics_config")

# Select active PostgreSQL and VM configurations
silver_config_df = (
    config_df
    .filter(
        (F.col("is_active") == True) &
        (F.lower(F.col("source_cloud")) == "azure") &
        (F.lower(F.col("service_type")).isin("postgresql", "vm"))
    )
    .withColumn(
        "silver_aggregations",

        F.when(
            F.col("aggregation") == "Maximum",
            F.lit("MAX,P95,COUNT")
        )

        .when(
            F.col("aggregation") == "Average",
            F.lit("AVG,P95")
        )

        .when(
            F.col("aggregation") == "Total",
            F.lit("SUM")
        )

        .otherwise(F.lit(None).cast("string"))
    )
)

# Display new configuration
display(
    silver_config_df.select(
        "service_type",
        "metric_name",
        "aggregation",
        "granularity_iso",
        "unit",
        "silver_aggregations"
    ).orderBy(
        "service_type",
        "metric_name",
        "aggregation"
    )
)

print("Total configurations:", silver_config_df.count())
