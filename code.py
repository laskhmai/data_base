# Cell 13 - All active VM metrics backfill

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

# Step 3 - Load active metrics configurations
active_config = (
    spark.table(f"{CAT}.metrics_config")
    .filter(F.lower("source_cloud") == "azure")
    .filter(F.lower("service_type").isin("vm", "postgresql"))
    .filter(F.col("is_active") == True)
)

# Step 4 - Select active VM metrics dynamically
vm_metric_names = [
    row["metric_name"]
    for row in active_config
    .filter(F.lower("service_type") == "vm")
    .select("metric_name")
    .distinct()
    .collect()
]

assert vm_metric_names, "No active VM metrics found"

# Step 5 - Reuse previously verified VM
VM = "Microsoft.Compute/virtualMachines"

assert RID.lower() == VERIFIED_RID.lower()
assert "/providers/microsoft.compute/virtualmachines/" in RID.lower()

print("Selected VM:", RID.split("/")[-1])
print("Active VM metrics:", vm_metric_names)
print("Backfill dates: 2026-12-20 to 2026-12-22")

# Step 6 - Execute all active VM metrics
vm_all_result = run(
    "azure",
    "metrics",
    service_type=VM,
    backfill=True,
    backfill_start="2026-12-20",
    backfill_end="2026-12-22",
    metric_names=vm_metric_names,
    resource_ids=[RID],
    output_dir="/tmp/cldcost_backfill"
)

# Step 7 - Display execution results
print("VM all metrics result:", vm_all_result)