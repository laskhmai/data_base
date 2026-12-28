%sql

SELECT
    service_type,
    aggregation,
    silver_aggregations,
    COUNT(*) AS total_records,
    COUNT(avg_value) AS avg_records,
    COUNT(max_value) AS max_records,
    COUNT(p95_value) AS p95_records,
    COUNT(count_value) AS count_records,
    COUNT(sum_value) AS sum_records
FROM corporate_information_technology_staging_dev_000.cldcostop.metrics_silver_test
GROUP BY
    service_type,
    aggregation,
    silver_aggregations
ORDER BY
    service_type,
    aggregation
