We have started testing our modified backfill framework
in Databricks DEV.

Our current requirement is to collect the last 30 completed
UTC days of available historical metrics for currently
active Azure VMs and PostgreSQL Flexible Servers only.

During our three-day backfill test for one VM, we received
the following error:

resource_ids matched none of the
microsoft.compute/virtualmachines resources

We investigated the selected VM in the Silver resources
table and confirmed:

- Exact resource ID match: 1
- Case-insensitive match: 1
- is_deleted = true

The execution logs also reported 32,639 VM resources
from Silver.

Please review the existing Development folder and verify:

1. Does the framework already exclude deleted resources
   using is_deleted = false?

2. Does it collect only unique active resource IDs?

3. Why could the selected deleted VM have been excluded?
   Confirm the exact filtering logic.

4. What does the count of 32,639 represent? Provide a
   read-only SQL query to verify unique active VM counts
   in Databricks.

5. If a currently active resource was created only
   10 days ago, how does the framework handle the
   remaining 20 days without metrics?

6. Does the KQL fallback exclude deleted resources
   and handle pagination correctly?

7. Confirm that backfill writes only to our test tables:
   - metrics_2
   - pipeline_run_log_metrics_test

8. Confirm that the existing daily pipeline remains
   unaffected.

9. Provide a read-only Databricks query to select one
   eligible active VM using the same filtering conditions
   as the framework for our three-day test.

Please provide findings with filenames and line numbers.
Clearly separate confirmed findings from assumptions.

IMPORTANT:
- Review only.
- Do not modify any files.
- Do not execute ingestion.
- Do not change YAML or existing tables.
- Do not create additional files.
- Recommend changes only if necessary.