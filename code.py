%sql
USE CATALOG corporate_information_technology_raw_dev_000;
USE SCHEMA cldcostop;

SELECT current_catalog(), current_schema();

%sql
CREATE TABLE metrics_2
USING DELTA
AS
SELECT *
FROM corporate_information_technology_raw_dev_000.cldcostop.metrics
WHERE 1 = 0;


%sql
CREATE TABLE metrics_2
USING DELTA
AS
SELECT *
FROM corporate_information_technology_raw_dev_000.cldcostop.metrics
WHERE 1 = 0;
