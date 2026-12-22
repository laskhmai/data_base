We have successfully created two separate testing Delta
tables in our Databricks DEV environment.

Both tables are verified to contain zero records.

Metrics test table:
corporate_information_technology_raw_dev_000.cldcostop.metrics_2

Execution log test table:
corporate_information_technology_raw_dev_000.cldcostop.pipeline_run_log_metrics_test

Our requirement is to isolate all testing from the
existing daily pipeline and its original tables.

Please perform the following in the Development folder only:

1. Inspect configs/azure.yaml and core/pipeline.py to
   identify how metrics and logging tables are resolved.

2. Redirect the metrics destination to metrics_2.

3. Redirect the metrics execution log to
   pipeline_run_log_metrics_test.

4. Ensure all backfill duplicate checks, existing-record
   lookups, recovery checks, success markers and writes
   use the new testing tables.

5. Keep metrics_config and Silver inventory source tables
   unchanged and read-only.

6. Verify there are no hardcoded references that could
   accidentally write to the original metrics or
   pipeline_run_log_metrics tables.

7. Prefer configuration-only changes if supported.
   Avoid unnecessary Python modifications.

8. Keep the default backfill_days at 30.
   We will override it with backfill_days=3 from our
   Databricks notebook during testing.

9. Provide a read-only notebook validation cell that
   prints the resolved fully qualified destination and
   logging table names before ingestion. Make it stop
   if either destination differs from our test tables.

10. Show exactly which files and lines were modified,
    including before and after comparisons.

Do not modify original_code.
Do not create additional files.
Do not connect to Azure, Synapse or Databricks.
Do not execute ingestion.
Do not commit or push anything.