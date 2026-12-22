%sql
CREATE TABLE corporate_information_technology_raw_dev_000.cldcostop.metrics_2
LIKE corporate_information_technology_raw_dev_000.cldcostop.metrics;


%sql
CREATE TABLE corporate_information_technology_raw_dev_000.cldcostop.pipeline_run_log_metrics_test
LIKE corporate_information_technology_raw_dev_000.cldcostop.pipeline_run_log_metrics;


%sql
SELECT 'metrics_2' AS table_name, COUNT(*) AS total_rows
FROM corporate_information_technology_raw_dev_000.cldcostop.metrics_2

UNION ALL

SELECT 'pipeline_run_log_metrics_test', COUNT(*)
FROM corporate_information_technology_raw_dev_000.cldcostop.pipeline_run_log_metrics_test;