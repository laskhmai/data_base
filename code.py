# Cell 10 - PostgreSQL controlled backfill

import os
from core import pipeline
from core.pipeline import run

# Load the latest configuration
cfg = pipeline._load_config(
    os.path.join(repo, "configs", "azure.yaml"),
    collector="inventory",
    runtime="databricks"
)

CAT = "corporate_information_technology_raw_dev_000.cldcostop"

# Verify test destinations
assert pipeline._table_name(
    cfg, "metrics"
) == f"{CAT}.metrics_2"

assert pipeline._table_name(
    cfg, "metrics_log"
) == f"{CAT}.pipeline_run_log_metrics_test"

# PostgreSQL service type
PG_SERVICE = "Microsoft.DBforPostgreSQL/flexibleServers"

# Validate selected PostgreSQL resource
assert PG_RID.lower() in pg_map
assert "/providers/microsoft.dbforpostgresql/flexibleservers/" in PG_RID.lower()

print("Selected PostgreSQL server:", PG_RID.split("/")[-1])
print("Test destinations verified")

# Execute historical backfill
pg_result = run(
    "azure",
    "metrics",
    service_type=PG_SERVICE,
    backfill=True,
    backfill_start="2026-12-20",
    backfill_end="2026-12-22",
    metric_names=["cpu_percent"],
    resource_ids=[PG_RID],
    output_dir="/tmp/cldcost_backfill"
)

print("PostgreSQL backfill result:", pg_result)