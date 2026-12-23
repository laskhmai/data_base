import os
from core import pipeline
from collectors.azure.metrics import bronze

print("Loaded file:", bronze.__file__)

assert os.path.realpath(bronze.__file__) == os.path.realpath(
    os.path.join(repo, "collectors", "azure", "metrics", "bronze.py")
)

for func in [
    "_list_batch_strict",
    "_lookup_states",
    "_discover_batch",
    "_discover_resources_kql"
]:
    assert hasattr(bronze, func), f"Missing {func}"
    print(func, "OK")

cfg = pipeline._load_config(
    os.path.join(repo, "configs", "azure.yaml"),
    collector="inventory",
    runtime="databricks"
)

attempts = cfg["metrics_collection"]["backfill_discovery_attempts"]

print("Discovery attempts:", attempts)

CAT = "corporate_information_technology_raw_dev_000.cldcostop"

assert attempts == 3
assert pipeline._table_name(cfg, "metrics") == f"{CAT}.metrics_2"
assert pipeline._table_name(cfg, "metrics_log") == f"{CAT}.pipeline_run_log_metrics_test"

print("Updated code verified")
print("Test destinations verified")