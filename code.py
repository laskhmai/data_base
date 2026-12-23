# Cell 14 - All active PostgreSQL metrics backfill

import os
from core import pipeline
from core.pipeline import run
from pyspark.sql import functions as F

# Step 1 - Load configuration
cfg = pipeline._load_config(
    os.path.join(repo, "configs", "azure.yaml"),
    collector="inventory",
    runtime="databricks"
)

CAT = "corporate_information_technology_raw_dev_000.cldcostop"

# Step 2 - Verify test destinations
assert pipeline._table_name(
    cfg, "metrics"
) == f"{CAT}.metrics_2"

assert pipeline._table_name(
    cfg, "metrics_log"
) == f"{CAT}.pipeline_run_log_metrics_test"

print("Test destinations verified")

# Step 3 - Load active PostgreSQL configurations
pg_config = (
    spark.table(f"{CAT}.metrics_config")
    .filter(F.lower("source_cloud") == "azure")
    .filter(F.lower("service_type") == "postgresql")
    .filter(F.col("is_active") == True)
)

# Step 4 - Get metric names dynamically
pg_metric_names = [
    row["metric_name"]
    for row in pg_config
    .select("metric_name")
    .distinct()
    .collect()
]

assert pg_metric_names, "No active PostgreSQL metrics found"

# Step 5 - Validate selected PostgreSQL server
PG_SERVICE = "Microsoft.DBforPostgreSQL/flexibleServers"

assert PG_RID.lower() in pg_map

assert (
    "/providers/microsoft.dbforpostgresql/flexibleservers/"
    in PG_RID.lower()
)

print("Selected PostgreSQL server:", PG_RID.split("/")[-1])
print("Active metric names:", pg_metric_names)
print("Total metric names:", len(pg_metric_names))
print("Total active configurations:", pg_config.count())
print("Backfill dates: 2026-12-20 to 2026-12-22")

# Step 6 - Execute PostgreSQL backfill
pg_all_result = run(
    "azure",
    "metrics",
    service_type=PG_SERVICE,
    backfill=True,
    backfill_start="2026-12-20",
    backfill_end="2026-12-22",
    metric_names=pg_metric_names,
    resource_ids=[PG_RID],
    output_dir="/tmp/cldcost_backfill"
)

# Step 7 - Display results
print("PostgreSQL all metrics result:", pg_all_result)