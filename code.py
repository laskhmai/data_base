Before we move this modified framework into Databricks,
please perform a complete review of your backfill changes.

Verify the following:

1. Existing daily pipeline behaviour remains unchanged.

2. Backfill includes exactly the last 30 completed UTC days
   and excludes today's incomplete date.

3. Existing Bronze records are preserved.

4. Duplicate prevention correctly considers resource_id,
   metric_name, aggregation, granularity_iso, metric_timestamp
   and any other required identity fields.

5. Verify duplicate prevention within the incoming batch
   and against existing Delta records.

6. Verify that partial API failures do not get incorrectly
   marked as successful.

7. Verify that rerunning an interrupted backfill safely
   resumes missing data.

8. Check whether duplicate detection could cause driver
   memory issues.

9. Check API throttling and execution performance using
   our observed Databricks counts:
   PostgreSQL: 746 resources and 19 metric combinations.
   VM: 1062 resources and 4 metric combinations.

10. Perform offline functional testing using mocked data,
    including existing records, missing records, duplicate
    records and partial failures.

11. Confirm whether the proposed smoke test can be limited
    to one resource, one metric and one completed day.

12. Confirm that the Development copy points to the intended
    DEV tables and explain all tables that will be written.

Do not modify any files yet.
Do not create additional files.
Do not connect to Azure, Synapse or Databricks.
Do not execute live ingestion.
Do not commit or push.

Report PASS, FAIL or NOT VERIFIED for each check.