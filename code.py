We are continuing our Cloud 3.0 Metrics Migration project.

I have added the existing Databricks ingestion framework
developed by my teammate under the Development folder.

First, read CLAUDE.md and README.md to understand our previous
Synapse analysis and project requirements.

Now perform a complete read-only analysis of the existing
Databricks code under the Development folder.

1. Explain the complete folder structure and the responsibility
   of each Python file.

2. Trace the complete execution flow for Azure metrics
   collection, specifically PostgreSQL and Virtual Machines.

3. Explain how the following components interact:
   - YAML configuration
   - metrics_config table
   - Authentication
   - Inventory and KQL fallback
   - Azure Monitor API
   - Bronze Delta table
   - Logging and crash recovery

4. Identify exactly where the number of historical days for
   metrics collection is controlled.

5. Investigate these parameters and whether they are actually
   used during execution:
   - back_period_days
   - collection_window_days
   - backfill_days

6. We currently have only one day of metrics data in
   Databricks. We need to collect the last 30 completed days
   for PostgreSQL and Virtual Machines using the existing
   framework.

7. Determine whether this can be achieved through an existing
   configuration change alone. Identify the exact file,
   line number, current value and required value.

8. Check how rerunning the collector handles duplicates,
   existing data, overwrite operations and API throttling.

9. Explain how to trigger each service independently from
   the existing Collector notebook.

10. Compare the existing Databricks metrics framework with
    our previously documented Synapse implementation.

IMPORTANT:
- Do not modify any existing code.
- Do not create any new files, scripts or logs.
- Do not modify original_code.
- Do not connect to any database or Azure API.
- Do not execute the ingestion pipeline.
- Do not commit or push anything.
- Do not assume configuration parameters are functional.
  Verify their actual usage in the source code.
- Provide your findings in the terminal only.
- Explain everything in simple English with file names
  and line numbers.