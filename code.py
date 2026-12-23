# Cell 8 - Idempotency validation

from core.pipeline import run

# Verify test destinations
assert pipeline._table_name(
    cfg, "metrics"
) == f"{CAT}.metrics_2"

assert pipeline._table_name(
    cfg, "metrics_log"
) == f"{CAT}.pipeline_run_log_metrics_test"

# Use the same VM
assert RID.lower() == VERIFIED_RID.lower()

print("Selected VM:", RID.split("/")[-1])

# Record count before rerun
before_count = df.count()

print("Records before rerun:", before_count)

# Rerun the same historical dates
rerun_result = run(
    "azure",
    "metrics",
    service_type=VM,
    backfill=True,
    backfill_start="2026-12-20",
    backfill_end="2026-12-22",
    metric_names=["Percentage CPU"],
    resource_ids=[RID],
    output_dir="/tmp/cldcost_backfill"
)

print("Rerun result:", rerun_result)