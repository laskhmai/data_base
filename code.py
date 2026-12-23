import os
from core import pipeline
from core.pipeline import run
from collectors.azure.metrics import bronze

REPO = repo

assert os.path.realpath(bronze.__file__) == os.path.realpath(
    os.path.join(REPO, "collectors", "azure", "metrics", "bronze.py")
)

assert os.path.realpath(pipeline.__file__) == os.path.realpath(
    os.path.join(REPO, "core", "pipeline.py")
)

CAT = "corporate_information_technology_raw_dev_000.cldcostop"

cfg = pipeline._load_config(
    os.path.join(REPO, "configs", "azure.yaml"),
    collector="inventory",
    runtime="databricks"
)

# Verify test destinations
assert pipeline._table_name(cfg, "metrics") == f"{CAT}.metrics_2"
assert pipeline._table_name(cfg, "metrics_log") == f"{CAT}.pipeline_run_log_metrics_test"
assert cfg["metrics_collection"]["backfill_discovery_attempts"] >= 1

# Select one VM
VM = "Microsoft.Compute/virtualMachines"
VM_INDEX = 0  # Change based on Cell 5 output

RID = found["VM"][VM_INDEX]["id"]

assert RID.lower().startswith("/subscriptions/")
assert "/providers/microsoft.compute/virtualmachines/" in RID.lower()

print("Selected VM:", found["VM"][VM_INDEX]["name"])
print("Test destinations verified")

# Execute controlled backfill
result = run(
    "azure",
    "metrics",
    service_type=VM,
    backfill=True,
    backfill_days=3,
    metric_names=["Percentage CPU"],
    resource_ids=[RID],
    output_dir="/tmp/cldcost_backfill"
)

print(result)