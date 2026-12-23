We have completed the live KQL resource discovery
validation in Databricks.

Results:
- Subscriptions: 196
- VM discovery: 4,972
- PostgreSQL discovery: 840
- Duplicate IDs: 0
- Missing IDs: 0

Silver inventory results:
- Active VMs: 6,609
- Active PostgreSQL: 840

We use the same service principal for resource discovery.

Before modifying any code, I want to investigate
the VM count difference of 1,637.

Please review the exact KQL query currently used by
the modified backfill implementation.

Provide a read-only Databricks Python notebook cell
that reuses our existing authentication and subscription
discovery and performs the following checks:

1. Count all Virtual Machines using only the resource
   type filter, without provisioning-state exclusions.

2. Count Virtual Machines using the existing backfill
   KQL filters.

3. Group VM counts by provisioning state, including
   null or missing provisioning states.

4. Show the number excluded by each filter.

5. Compare subscription-level VM counts using the
   same subscription scope.

6. Verify whether any additional implicit filters
   are applied during resource discovery.

Use proper subscription batching and pagination
where required.

Do not hardcode resource counts.
Do not modify any framework files.
Do not call Azure Monitor metrics APIs.
Do not write anything to Delta tables.

Provide only read-only diagnostic notebook code.
