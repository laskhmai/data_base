# Cell 4 - Identify an existing VM for testing

vm_df = spark.sql("""
SELECT
    resource_id,
    resource_name,
    metric_name,
    aggregation,
    granularity_iso,
    COUNT(*) AS total_rows
FROM corporate_information_technology_raw_dev_000.cldcostop.metrics
WHERE LOWER(resource_type) = 'microsoft.compute/virtualmachines'
AND LOWER(metric_name) = 'percentage cpu'
AND resource_id IS NOT NULL
GROUP BY
    resource_id,
    resource_name,
    metric_name,
    aggregation,
    granularity_iso
ORDER BY total_rows DESC
LIMIT 10
""")

display(vm_df)