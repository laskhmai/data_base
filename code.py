%python

from pyspark.sql import functions as F
import math

spark.conf.set("spark.sql.session.timeZone", "UTC")

BRONZE_TABLE = (
    "corporate_information_technology_raw_dev_000"
    ".cldcostop.metrics_2"
)

SILVER_TABLE = (
    "corporate_information_technology_staging_dev_000"
    ".cldcostop.metrics_silver_test"
)

# Select one metric and one hour
METRIC = "active_connections"
AGGREGATION = "Maximum"

START_TIME = "2026-11-23 06:00:00"
END_TIME = "2026-11-23 07:00:00"

# Read one Silver record
silver_sample = (
    spark.table(SILVER_TABLE)
    .filter(
        (F.col("service_type") == "postgresql") &
        (F.col("metric_name") == METRIC) &
        (F.col("aggregation") == AGGREGATION) &
        (F.col("granularity_iso") == "PT5M") &
        (F.col("hour_start") == F.to_timestamp(F.lit(START_TIME)))
    )
)

silver_row = silver_sample.first()

assert silver_row is not None, "No Silver record found"

RESOURCE_ID = silver_row["resource_id"]

# Read corresponding Bronze records
bronze_sample = (
    spark.table(BRONZE_TABLE)
    .filter(
        (F.lower("resource_id") == RESOURCE_ID.lower()) &
        (F.col("metric_name") == METRIC) &
        (F.col("aggregation") == AGGREGATION) &
        (F.col("granularity_iso") == "PT5M") &
        (F.to_timestamp("metric_timestamp") >=
            F.to_timestamp(F.lit(START_TIME))) &
        (F.to_timestamp("metric_timestamp") <
            F.to_timestamp(F.lit(END_TIME)))
    )
    .select(
        "metric_timestamp",
        "metric_name",
        "aggregation",
        "metric_value"
    )
    .orderBy("metric_timestamp")
)

print("========== ORIGINAL BRONZE DATA ==========")

display(bronze_sample)

# Independent calculation using Python
values = sorted([
    float(row["metric_value"])
    for row in bronze_sample.collect()
    if row["metric_value"] is not None
])

assert values, "No Bronze values found"

position = (len(values) - 1) * 0.95

lower = math.floor(position)
upper = math.ceil(position)

p95 = (
    values[lower] +
    (values[upper] - values[lower]) *
    (position - lower)
)

print("========== MANUAL CALCULATION ==========")

print("Original values:", values)
print("Maximum:", max(values))
print("Minimum:", min(values))
print("Average:", sum(values) / len(values))
print("Sum:", sum(values))
print("Count:", len(values))
print("P95:", p95)

print("========== SILVER TABLE RESULT ==========")

display(
    silver_sample.select(
        "metric_name",
        "aggregation",
        "hour_start",
        "silver_aggregations",
        "avg_value",
        "max_value",
        "p95_value",
        "count_value",
        "sum_value"
    )
)

print("========== COMPARISON ==========")

checks = {
    "MAX": (max(values), silver_row["max_value"]),
    "P95": (p95, silver_row["p95_value"]),
    "COUNT": (len(values), silver_row["count_value"])
}

for name, (expected, actual) in checks.items():

    status = (
        "PASS"
        if actual is not None
        and math.isclose(expected, actual, abs_tol=1e-9)
        else "FAIL"
    )

    print(
        f"{name} | Bronze calculated: {expected} "
        f"| Silver: {actual} | {status}"
    )
