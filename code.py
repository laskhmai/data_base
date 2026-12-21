%sql
DESCRIBE TABLE
corporate_information_technology_raw_dev_000.cldcostop.metrics



%sql
SELECT
    resource_type,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT resource_id) AS total_resources,
    COUNT(DISTINCT metric_name) AS unique_metrics,
    MIN(metric_timestamp) AS first_timestamp,
    MAX(metric_timestamp) AS latest_timestamp,
    COUNT(DISTINCT TO_DATE(metric_timestamp)) AS days_available
FROM corporate_information_technology_raw_dev_000.cldcostop.metrics
GROUP BY resource_type
ORDER BY total_rows DESC


%sql
SELECT
    resource_type,
    metric_name,
    aggregation,
    granularity_iso,
    unit,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT resource_id) AS resource_count,
    MIN(metric_timestamp) AS first_timestamp,
    MAX(metric_timestamp) AS latest_timestamp
FROM corporate_information_technology_raw_dev_000.cldcostop.metrics
GROUP BY
    resource_type,
    metric_name,
    aggregation,
    granularity_iso,
    unit
ORDER BY
    resource_type,
    metric_name,
    aggregation
    
    
    
    %sql
SELECT
    TO_DATE(metric_timestamp) AS metric_date,
    resource_type,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT resource_id) AS resources,
    COUNT(DISTINCT metric_name) AS unique_metrics
FROM corporate_information_technology_raw_dev_000.cldcostop.metrics
GROUP BY
    TO_DATE(metric_timestamp),
    resource_type
ORDER BY metric_date DESC, resource_type
%sql
SELECT *
FROM corporate_information_technology_raw_dev_000.cldcostop.metrics_config
LIMIT 100



