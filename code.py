import inspect
import os
from core import pipeline

cfg = pipeline._load_config(
    os.path.join(repo, "configs", "azure.yaml"),
    collector="inventory",
    runtime="databricks"
)

metrics_table = pipeline._table_name(cfg, "metrics")
log_table = pipeline._table_name(cfg, "metrics_log")

print("Pipeline path:", pipeline.__file__)
print("Metrics destination:", metrics_table)
print("Log destination:", log_table)
print("Backfill days:",
      cfg["metrics_collection"]["backfill_days"])

params = inspect.signature(pipeline.run).parameters

print("Backfill supported:", "backfill" in params)
print("Resource filter supported:", "resource_ids" in params)

CAT = "corporate_information_technology_raw_dev_000.cldcostop"

assert os.path.realpath(pipeline.__file__) == os.path.realpath(
    os.path.join(repo, "core", "pipeline.py")
), "Wrong repository loaded"

assert metrics_table == f"{CAT}.metrics_2"
assert log_table == f"{CAT}.pipeline_run_log_metrics_test"
assert "backfill" in params
assert "resource_ids" in params

print("Configuration validation successful")