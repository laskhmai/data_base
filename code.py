# Cell 5 - Three-day backfill for one VM

from core import pipeline
from datetime import datetime, timezone, timedelta
import os

# Select one VM from Cell 4
RID = vm_df.first()["resource_id"]

# Calculate the last three completed UTC days
today = datetime.now(timezone.utc).date()
start_date = today - timedelta(days=3)
end_date = today - timedelta(days=1)

# Recheck test table destinations before writing
cfg = pipeline._load_config(
    os.path.join(repo, "configs", "azure.yaml"),
    collector="inventory",
    runtime="databricks"
)

CAT = "corporate_information_technology_raw_dev_000.cldcostop"

assert pipeline._table_name(cfg, "metrics") == f"{CAT}.metrics_2"
assert pipeline._table_name(cfg, "metrics_log") == f"{CAT}.pipeline_run_log_metrics_test"
assert spark.catalog.tableExists(f"{CAT}.metrics_2")
assert spark.catalog.tableExists(f"{CAT}.pipeline_run_log_metrics_test")
assert RID and RID.strip()

print("Test destinations verified")
print("Start date:", start_date)
print("End date:", end_date)
print("Metric: Percentage CPU")
print("Resource count: 1")

# Execute backfill
summary = pipeline.run(
    provider="azure",
    collector="metrics",
    runtime="databricks",
    service_type="Microsoft.Compute/virtualMachines",
    backfill=True,
    backfill_start=str(start_date),
    backfill_end=str(end_date),
    metric_names=["Percentage CPU"],
    resource_ids=[RID],
    output_dir="/tmp/cldcost_backfill"
)

print("Backfill summary:", summary)