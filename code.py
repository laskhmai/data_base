# Cell 9 - Resource count validation

display(spark.sql("""
SELECT
    LOWER(resource_type) AS resource_type,

    COUNT(*) AS total_rows,

    COUNT(DISTINCT LOWER(TRIM(resource_id)))
        AS unique_resources,

    COUNT(DISTINCT CASE
        WHEN LOWER(CAST(is_deleted AS STRING)) = 'false'
        THEN LOWER(TRIM(resource_id))
    END) AS active_resources,

    COUNT(DISTINCT CASE
        WHEN LOWER(CAST(is_deleted AS STRING)) = 'true'
        THEN LOWER(TRIM(resource_id))
    END) AS deleted_resources,

    COUNT(CASE
        WHEN is_deleted IS NULL THEN 1
    END) AS unknown_status_rows

FROM corporate_information_technology_staging_dev_000.cldcostop.resources

WHERE LOWER(resource_type) IN (
    'microsoft.compute/virtualmachines',
    'microsoft.dbforpostgresql/flexibleservers'
)

GROUP BY LOWER(resource_type)
"""))
