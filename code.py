
from pyspark.sql import functions as F

PG_TYPE = "microsoft.dbforpostgresql/flexibleservers"

# Read existing PostgreSQL CPU metrics
pg_existing = (
    spark.table(f"{CAT}.metrics")
    .filter(F.lower("resource_id").contains(
        "/providers/microsoft.dbforpostgresql/flexibleservers/"
    ))
    .filter(F.lower("metric_name") == "cpu_percent")
    .filter(F.col("_metric_date") == "2026-12-20")
    .filter(F.col("metric_value").isNotNull())
    .filter(F.col("granularity_iso") == "PT5M")
    .filter(F.col("aggregation").isin("Average", "Maximum"))
    .groupBy(F.lower("resource_id").alias("rid"))
    .agg(
        F.count("*").alias("total_records"),
        F.countDistinct("aggregation").alias("aggregations"),
        F.countDistinct(
            "aggregation", "metric_timestamp"
        ).alias("unique_points")
    )
    .filter(F.col("aggregations") == 2)
    .orderBy(F.desc("unique_points"), "rid")
)

# Get PostgreSQL resources from previous KQL discovery
pg_map = {
    resource["id"].lower(): resource
    for resources in found.values()
    for resource in resources
    if resource.get("type", "").lower() == PG_TYPE
}

# Compare existing metrics with discovered resources
pg_matches = [
    row for row in pg_existing.collect()
    if row["rid"] in pg_map
]

print("KQL PostgreSQL servers:", len(pg_map))
print("Matching PostgreSQL servers:", len(pg_matches))

for row in pg_matches[:10]:
    print(
        pg_map[row["rid"]]["name"],
        "Records:", row["total_records"],
        "Unique points:", row["unique_points"]
    )

# Select the server with the most unique CPU data points
assert pg_matches, "No matching PostgreSQL servers found"

PG_RID = pg_map[pg_matches[0]["rid"]]["id"]

print("Selected PostgreSQL server:", PG_RID.split("/")[-1])