from pyspark.sql import functions as F

CAT = "corporate_information_technology_raw_dev_000.cldcostop"

existing = (
    spark.table(f"{CAT}.metrics")
    .filter(F.lower("metric_name") == "percentage cpu")
    .filter(F.col("_metric_date").between(
        "2026-12-20", "2026-12-22"
    ))
    .filter(F.col("metric_value").isNotNull())
    .groupBy(
        F.lower("resource_id").alias("rid")
    )
    .agg(
        F.count("*").alias("total_records"),
        F.countDistinct("_metric_date").alias("days_available")
    )
    .orderBy(
        F.desc("days_available"),
        F.desc("total_records")
    )
)

# Match against KQL-discovered VMs
vm_map = {
    vm["id"].lower(): vm
    for vm in found["VM"]
}

matches = [
    row for row in existing.collect()
    if row["rid"] in vm_map
]

print("Matching VMs:", len(matches))

for row in matches[:10]:
    print(
        vm_map[row["rid"]]["name"],
        "Days:", row["days_available"],
        "Records:", row["total_records"]
    )

if matches:
    VERIFIED_RID = vm_map[matches[0]["rid"]]["id"]
    print("Selected VM:", vm_map[matches[0]["rid"]]["name"])
else:
    print("No matching VMs found for these dates.")