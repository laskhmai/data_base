# Cell 17 - Controlled 30-day backfill
# One VM and one PostgreSQL server

import os
import time
from datetime import date, timedelta
from pyspark.sql import functions as F
from core import pipeline
from core.pipeline import run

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

# Step 3 - Use the same 30-day window as Cell 16

BACKFILL_START = "2026-11-23"
BACKFILL_END = "2026-12-22"

days = (
    date.fromisoformat(BACKFILL_END)
    - date.fromisoformat(BACKFILL_START)
).days + 1

assert days == 30

print("Start date:", BACKFILL_START)
print("End date:", BACKFILL_END)
print("Total days:", days)

# Step 4 - Load active configurations

active_config = (
    spark.table(f"{CAT}.metrics_config")
    .filter(F.lower("source_cloud") == "azure")
    .filter(F.col("is_active") == True)
    .filter(
        F.lower("service_type").isin("vm", "postgresql")
    )
)

# Step 5 - Extract active metric names

def get_metric_names(service):

    return sorted([
        row["metric_name"]
        for row in (
            active_config
            .filter(F.lower("service_type") == service)
            .select("metric_name")
            .distinct()
            .collect()
        )
    ])

vm_metric_names = get_metric_names("vm")

pg_metric_names = get_metric_names("postgresql")

assert vm_metric_names, "No active VM metrics found"
assert pg_metric_names, "No active PostgreSQL metrics found"

print("VM metrics:", vm_metric_names)
print("PostgreSQL metrics:", pg_metric_names)

# Step 6 - Verify previously selected resources

VM = "Microsoft.Compute/virtualMachines"

PG_SERVICE = "Microsoft.DBforPostgreSQL/flexibleServers"

assert RID.lower() == VERIFIED_RID.lower()

assert "/providers/microsoft.compute/virtualmachines/" in RID.lower()

assert PG_RID.lower() in pg_map

assert "/providers/microsoft.dbforpostgresql/flexibleservers/" in PG_RID.lower()

print("Selected VM:", RID.split("/")[-1])

print("Selected PostgreSQL:", PG_RID.split("/")[-1])

# Step 7 - Execute VM backfill

print("\nStarting VM 30-day backfill")

vm_start_time = time.time()

vm_30day_result = run(
    "azure",
    "metrics",
    service_type=VM,
    backfill=True,
    backfill_start=BACKFILL_START,
    backfill_end=BACKFILL_END,
    metric_names=vm_metric_names,
    resource_ids=[RID],
    output_dir="/tmp/cldcost_backfill"
)

vm_duration = round(time.time() - vm_start_time, 2)

print("VM result:", vm_30day_result)
print("VM duration in seconds:", vm_duration)

assert vm_30day_result["units_failed"] == 0
assert vm_30day_result["units_partial"] == 0

# Step 8 - Execute PostgreSQL backfill

print("\nStarting PostgreSQL 30-day backfill")

pg_start_time = time.time()

pg_30day_result = run(
    "azure",
    "metrics",
    service_type=PG_SERVICE,
    backfill=True,
    backfill_start=BACKFILL_START,
    backfill_end=BACKFILL_END,
    metric_names=pg_metric_names,
    resource_ids=[PG_RID],
    output_dir="/tmp/cldcost_backfill"
)

pg_duration = round(time.time() - pg_start_time, 2)

print("PostgreSQL result:", pg_30day_result)
print("PostgreSQL duration in seconds:", pg_duration)

assert pg_30day_result["units_failed"] == 0
assert pg_30day_result["units_partial"] == 0

# Step 9 - Execution summary

print("\n========== 30-DAY BACKFILL SUMMARY ==========")

print("Start date:", BACKFILL_START)
print("End date:", BACKFILL_END)

print("VM result:", vm_30day_result)

print("PostgreSQL result:", pg_30day_result)

print(
    "Total newly written records:",
    vm_30day_result["metrics"]
    + pg_30day_result["metrics"]
)

print(
    "Total execution time in minutes:",
    round((vm_duration + pg_duration) / 60, 2)
)

print("Controlled backfill execution completed")