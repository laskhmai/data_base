# Cell 3 - Azure VM and PostgreSQL 30-Day Backfill

import os
import time

from datetime import date, datetime, timezone, timedelta
from pyspark.sql import functions as F
from core import pipeline
from core.pipeline import run


# =====================================================
# 1. Backfill parameters
# =====================================================

BACKFILL_START = "2026-11-23"
BACKFILL_END = "2026-12-22"

RUN_MODE = "TEST"

RUN_VM = False
RUN_POSTGRESQL = True

OUTPUT_DIR = "/tmp/cldcost_backfill"

CAT = "corporate_information_technology_raw_dev_000.cldcostop"


# =====================================================
# 2. Validate backfill dates
# =====================================================

start_date = date.fromisoformat(BACKFILL_START)
end_date = date.fromisoformat(BACKFILL_END)

total_days = (end_date - start_date).days + 1

assert total_days == 30, "Expected exactly 30 days"

assert end_date < datetime.now(timezone.utc).date(), (
    "End date must be a completed UTC day"
)

assert RUN_MODE in ("TEST", "FULL")

assert RUN_VM or RUN_POSTGRESQL, "Select a service"

print("Backfill start:", BACKFILL_START)
print("Backfill end:", BACKFILL_END)
print("Total days:", total_days)
print("Execution mode:", RUN_MODE)


# =====================================================
# 3. Load existing Azure configuration
# =====================================================

cfg = pipeline._load_config(
    os.path.join(repo, "configs", "azure.yaml"),
    collector="inventory",
    runtime="databricks"
)


# =====================================================
# 4. Verify test destinations
# =====================================================

METRICS_TABLE = pipeline._table_name(
    cfg, "metrics"
)

LOG_TABLE = pipeline._table_name(
    cfg, "metrics_log"
)

assert METRICS_TABLE == f"{CAT}.metrics_2", (
    "Incorrect metrics destination"
)

assert LOG_TABLE == f"{CAT}.pipeline_run_log_metrics_test", (
    "Incorrect log destination"
)

assert os.path.realpath(pipeline.__file__) == os.path.realpath(
    os.path.join(repo, "core", "pipeline.py")
), "Wrong repository imported"

print("Metrics table:", METRICS_TABLE)
print("Log table:", LOG_TABLE)
print("Test destinations verified")


# =====================================================
# 5. Read active metric configurations
# =====================================================

active_config = (
    spark.table(f"{CAT}.metrics_config")
    .filter(F.lower("source_cloud") == "azure")
    .filter(F.col("is_active") == True)
    .filter(
        F.lower("service_type").isin(
            "vm", "postgresql"
        )
    )
)


# =====================================================
# 6. Service selection
# =====================================================

services = {}

if RUN_VM:

    services["vm"] = {
        "service_type": "Microsoft.Compute/virtualMachines",
        "resource_ids": (
            [VERIFIED_RID] if RUN_MODE == "TEST" else None
        )
    }

if RUN_POSTGRESQL:

    services["postgresql"] = {
        "service_type":
            "Microsoft.DBforPostgreSQL/flexibleServers",
        "resource_ids": (
            [PG_RID] if RUN_MODE == "TEST" else None
        )
    }


# =====================================================
# 7. Validate selected resources and configurations
# =====================================================

for service, details in services.items():

    service_config = (
        active_config
        .filter(F.lower("service_type") == service)
    )

    metric_names = sorted([
        row["metric_name"]
        for row in (
            service_config
            .select("metric_name")
            .distinct()
            .collect()
        )
    ])

    assert metric_names, f"No active metrics for {service}"

    details["metric_names"] = metric_names
    details["config_count"] = service_config.count()

    if RUN_MODE == "TEST":

        rid = details["resource_ids"][0]

        assert rid.lower().startswith("/subscriptions/")

        assert (
            f"/providers/{details['service_type'].lower()}/"
            in rid.lower()
        ), "Incorrect resource ID"

        print("Selected resource:", rid.split("/")[-1])

    print("\nService:", service)
    print("Active metrics:", metric_names)
    print("Total metrics:", len(metric_names))
    print("Active configurations:", details["config_count"])
    print("Expected units:", details["config_count"] * total_days)


# =====================================================
# 8. Execute historical backfill
# =====================================================

backfill_results = {}

execution_start = time.time()

for service, details in services.items():

    print(f"\nStarting {service.upper()} backfill")

    service_start = time.time()

    try:

        result = run(
            "azure",
            "metrics",
            service_type=details["service_type"],
            backfill=True,
            backfill_start=BACKFILL_START,
            backfill_end=BACKFILL_END,
            metric_names=(
                details["metric_names"]
                if RUN_MODE == "TEST"
                else None
            ),
            resource_ids=details["resource_ids"],
            output_dir=OUTPUT_DIR
        )

        if not result:
            raise RuntimeError("Pipeline returned no results")

        backfill_results[service] = {
            "result": result,
            "duration_minutes": round(
                (time.time() - service_start) / 60, 2
            ),
            "error": None
        }

        print("Execution result:", result)

    except Exception as error:

        backfill_results[service] = {
            "result": {},
            "duration_minutes": round(
                (time.time() - service_start) / 60, 2
            ),
            "error": str(error)
        }

        print(f"{service} execution failed:", error)


# =====================================================
# 9. Execution summary
# =====================================================

print("\n========== BACKFILL SUMMARY ==========")

total_written = 0
review_required = False

for service, details in backfill_results.items():

    result = details["result"]

    written = result.get("metrics", 0)
    partial = result.get("units_partial", 0)
    failed = result.get("units_failed", 0)

    total_written += written

    expected = services[service]["config_count"] * total_days

    accounted = sum(
        result.get(f"units_{status}", 0)
        for status in (
            "success", "test", "partial", "failed", "skipped"
        )
    )

    print("\nService:", service.upper())
    print("New records written:", written)
    print("Successful units:", result.get("units_success", 0))
    print("Test units:", result.get("units_test", 0))
    print("Partial units:", partial)
    print("Failed units:", failed)
    print("Skipped units:", result.get("units_skipped", 0))
    print("Expected units:", expected)
    print("Accounted units:", accounted)
    print("Duration in minutes:", details["duration_minutes"])
    print("Error:", details["error"])

    if partial or failed or details["error"] or accounted != expected:
        review_required = True

print("\nTotal newly written records:", total_written)

print(
    "Total execution time in minutes:",
    round((time.time() - execution_start) / 60, 2)
)

if review_required:
    print("RESULT: REVIEW REQUIRED")
else:
    print("RESULT: EXECUTION COMPLETED - VALIDATION PENDING")
