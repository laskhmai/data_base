%python

from pyspark.sql import functions as F

CAT = "corporate_information_technology_raw_dev_000.cldcostop"

# Identify subscription from screenshot prefix

subscription_prefix = "185d4a23"

original_df = spark.table(f"{CAT}.metrics")
backfill_df = spark.table(f"{CAT}.metrics_2")

subscription_ids = (
    original_df.select("resource_id")
    .union(backfill_df.select("resource_id"))
    .select(
        F.lower(
            F.split("resource_id", "/").getItem(2)
        ).alias("subscription_id")
    )
    .filter(
        F.col("subscription_id").startswith(subscription_prefix)
    )
    .distinct()
    .collect()
)

assert len(subscription_ids) == 1, (
    "Check subscription ID. Expected exactly one match."
)

SUBSCRIPTION_ID = subscription_ids[0]["subscription_id"]

print("Selected subscription:", SUBSCRIPTION_ID)


# Filter both tables

def filter_subscription(df):

    return df.filter(
        F.lower("resource_id").startswith(
            f"/subscriptions/{SUBSCRIPTION_ID}/"
        )
    )


metrics = filter_subscription(original_df)

metrics_2 = filter_subscription(backfill_df)


# 1. Original metrics table sample

print("========== ORIGINAL METRICS TABLE ==========")

display(
    metrics
    .orderBy(
        "resource_id",
        "metric_name",
        "aggregation",
        "metric_timestamp"
    )
    .limit(100)
)


# 2. Backfill metrics_2 table sample

print("========== BACKFILL METRICS_2 TABLE ==========")

display(
    metrics_2
    .orderBy(
        "resource_id",
        "metric_name",
        "aggregation",
        "metric_timestamp"
    )
    .limit(100)
)


# 3. Compare overall data coverage

def get_summary(df, table_name):

    return (
        df.agg(
            F.count("*").alias("total_records"),

            F.countDistinct(
                F.lower("resource_id")
            ).alias("total_resources"),

            F.countDistinct(
                "metric_name"
            ).alias("unique_metrics"),

            F.countDistinct(
                "config_id"
            ).alias("configurations"),

            F.countDistinct(
                "_metric_date"
            ).alias("available_days"),

            F.min("_metric_date").alias("first_date"),

            F.max("_metric_date").alias("last_date")
        )
        .withColumn("table_name", F.lit(table_name))
    )


print("========== TABLE COMPARISON ==========")

display(
    get_summary(metrics, "metrics")
    .unionByName(
        get_summary(metrics_2, "metrics_2")
    )
)


# 4. Compare daily metric counts

combined_df = (
    metrics.select(
        "_metric_date",
        "resource_id",
        "metric_name",
        "aggregation",
        "granularity_iso"
    )
    .withColumn("table_name", F.lit("metrics"))
    .unionByName(
        metrics_2.select(
            "_metric_date",
            "resource_id",
            "metric_name",
            "aggregation",
            "granularity_iso"
        )
        .withColumn("table_name", F.lit("metrics_2"))
    )
)

print("========== DAILY COMPARISON ==========")

display(
    combined_df
    .groupBy(
        "_metric_date",
        "metric_name",
        "aggregation",
        "granularity_iso"
    )
    .pivot("table_name", ["metrics", "metrics_2"])
    .count()
    .fillna(0)
    .orderBy(
        "_metric_date",
        "metric_name",
        "aggregation"
    )
)