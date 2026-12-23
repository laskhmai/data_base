%sql

WITH metrics_data AS (
    SELECT *
    FROM corporate_information_technology_raw_dev_000.cldcostop.metrics_2
    WHERE LOWER(resource_id) LIKE
          '%/microsoft.dbforpostgresql/flexibleservers/%'
      AND LOWER(element_at(split(resource_id, '/'), -1))
          = 'hithumtrans-dev'
      AND _metric_date BETWEEN '2026-11-23' AND '2026-12-22'
)

SELECT
    metric_name,
    aggregation,
    granularity_iso,

    COUNT(*) AS total_records,

    COUNT(DISTINCT _metric_date) AS available_days,

    MIN(_metric_date) AS first_date,

    MAX(_metric_date) AS last_date,

    COUNT(DISTINCT metric_timestamp) AS unique_timestamps,

    COUNT(*) - COUNT(DISTINCT metric_timestamp)
        AS extra_or_null_timestamps,

    SUM(
        CASE WHEN metric_value IS NULL THEN 1 ELSE 0 END
    ) AS null_values,

    CASE
        WHEN granularity_iso = 'PT5M' THEN 8640
        WHEN granularity_iso = 'PT30M' THEN 1440
        WHEN granularity_iso = 'PT1H' THEN 720
    END AS expected_records

FROM metrics_data

GROUP BY
    resource_id,
    metric_name,
    aggregation,
    granularity_iso

ORDER BY
    metric_name,
    aggregation;