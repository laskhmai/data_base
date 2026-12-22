# Cell 4 - KQL Resource Discovery Validation

import os
from core import pipeline
from collectors.azure.metrics import bronze

# Verify personal development folder
assert os.path.realpath(bronze.__file__) == os.path.realpath(
    os.path.join(repo, "collectors", "azure", "metrics", "bronze.py")
)

assert os.path.realpath(pipeline.__file__) == os.path.realpath(
    os.path.join(repo, "core", "pipeline.py")
)

# Load configuration
cfg = pipeline._load_config(
    os.path.join(repo, "configs", "azure.yaml"),
    collector="inventory",
    runtime="databricks"
)

# Verify test destinations
CAT = "corporate_information_technology_raw_dev_000.cldcostop"

assert pipeline._table_name(cfg, "metrics") == f"{CAT}.metrics_2"

assert pipeline._table_name(cfg, "metrics_log") == (
    f"{CAT}.pipeline_run_log_metrics_test"
)

print("Test destinations verified")

# Authentication
tp = pipeline._get_token_provider(
    "azure", cfg, "databricks", None
)

mcfg = bronze._build_metrics_cfg(cfg)

# Resource types
SERVICES = {
    "VM": "microsoft.compute/virtualmachines",
    "PostgreSQL": "microsoft.dbforpostgresql/flexibleservers"
}

collector = bronze.AzureMetricsCollector()

found = {}

for label, rtype in SERVICES.items():

    print(f"\n===== {label} Discovery =====")

    resources = collector._backfill_resources(
        cfg, tp.get_token, mcfg, rtype
    )

    ids = [
        (r.get("id") or "").strip().lower()
        for r in resources
    ]

    print("Total discovered:", len(resources))
    print("Unique resource IDs:", len(set(ids)))
    print("Duplicate IDs:", len(ids) - len(set(ids)))
    print("Missing IDs:", ids.count(""))

    assert resources, "No resources discovered"
    assert "" not in ids, "Missing resource IDs"
    assert len(ids) == len(set(ids)), "Duplicate IDs found"

    found[label] = resources

print("\nDiscovery validation completed")
