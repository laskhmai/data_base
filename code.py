# Cell 16 - Estimate 30-day backfill volume

import os
from datetime import datetime, timedelta, timezone
from pyspark.sql import functions as F
from core import pipeline
from collectors.azure.metrics import bronze

# Step 1 - Load configuration
cfg = pipeline._load_config(
    os.path.join(repo, "configs", "azure.yaml"),
    collector="inventory",
    runtime="databricks"
)

# Step 2 - Calculate last 30 completed UTC days
end_date = datetime.now(timezone.utc).date() - timedelta(days=1)
start_date = end_date - timedelta(days=29)

total_days = (end_date - start_date).days + 1

print("Backfill start:", start_date)
print("Backfill end:", end_date)
print("Total days:", total_days)

# Step 3 - Read active metric configurations
estimate_config = (
    spark.table(f"{CAT}.metrics_config")
    .filter(F.lower("source_cloud") == "azure")
    .filter(F.col("is_active") == True)
    .filter(
        F.lower("service_type").isin("vm", "postgresql")
    )
)

# Step 4 - Initialize Azure resource discovery
tp = pipeline._get_token_provider(
    "azure",
    cfg,
    "databricks",
    None
)

mcfg = bronze._build_metrics_cfg(cfg)

collector = bronze.AzureMetricsCollector()

services = {
    "vm": "microsoft.compute/virtualmachines",
    "postgresql": "microsoft.dbforpostgresql/flexibleservers"
}

# Step 5 - Data points per day
points_per_day = {
    "PT1M": 1440,
    "PT5M": 288,
    "PT15M": 96,
    "PT30M": 48,
    "PT1H": 24,
    "P1D": 1
}

estimate_results = []

# Step 6 - Calculate estimated volume
for service, resource_type in services.items():

    print(f"\nDiscovering {service} resources...")

    resources = collector._backfill_resources(
        cfg,
        tp.get_token,
        mcfg,
        resource_type
    )

    resource_count = len(resources)

    configs = (
        estimate_config
        .filter(F.lower("service_type") == service)
        .select(
            "config_id",
            "metric_name",
            "aggregation",
            "granularity_iso"
        )
        .collect()
    )

    assert configs, f"No active configs found for {service}"

    daily_records_per_resource = 0

    for row in configs:

        granularity = row["granularity_iso"]

        assert granularity in points_per_day, (
            f"Unsupported granularity: {granularity}"
        )

        daily_records_per_resource += points_per_day[
            granularity
        ]

    estimated_daily_records = (
        resource_count * daily_records_per_resource
    )

    estimated_total_records = (
        estimated_daily_records * total_days
    )

    resource_config_days = (
        resource_count * len(configs) * total_days
    )

    estimate_results.append((
        service,
        resource_count,
        len(configs),
        len(set(r["metric_name"] for r in configs)),
        daily_records_per_resource,
        estimated_daily_records,
        estimated_total_records,
        resource_config_days
    ))

# Step 7 - Display estimates
estimate_df = spark.createDataFrame(
    estimate_results,
    [
        "service_type",
        "resource_count",
        "active_configurations",
        "unique_metrics",
        "daily_records_per_resource",
        "estimated_daily_records",
        "estimated_30day_records",
        "resource_config_days"
    ]
)

display(estimate_df)

# Step 8 - Display combined volume
total_records = sum(row[6] for row in estimate_results)

total_work_units = sum(row[7] for row in estimate_results)

print("\n========== BACKFILL ESTIMATE ==========")

print("Start date:", start_date)
print("End date:", end_date)
print("Total days:", total_days)

print(f"Estimated records: {total_records:,}")
print(f"Resource-config-days: {total_work_units:,}")

print("Estimation completed. No metrics written.")