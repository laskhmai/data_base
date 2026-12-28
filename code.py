ALTER TABLE corporate_information_technology_raw_dev_000.cldcostop.metrics_config
ADD COLUMNS (
    silver_aggregations STRING
);



UPDATE corporate_information_technology_raw_dev_000.cldcostop.metrics_config
SET silver_aggregations =
    CASE
        WHEN aggregation = 'Maximum' THEN 'MAX,P95,COUNT'
        WHEN aggregation = 'Average' THEN 'AVG,P95'
        WHEN aggregation = 'Total' THEN 'SUM'
    END
WHERE LOWER(service_type) IN ('vm', 'postgresql')
  AND LOWER(source_cloud) = 'azure'
  AND is_active = TRUE
  AND silver_aggregations IS NULL;
