We executed your read-only VM discovery diagnostic
notebook in Databricks DEV.

Actual live results:

Subscriptions: 196
Batches: 4
Page size: 1000

Type-only VM count: 5412
Backfill-filtered VM count: 5392

Provisioning state breakdown:
Succeeded: 5173
Updating: 202
Creating: 35
Failed: 20
Deleting: 4

Another resource-type query returned 5439 VMs.

Multiple count consistency checks reported MISMATCH.

The actual backfill discovery then failed with:

ResourceDiscoveryError:
microsoft.compute/virtualmachines discovery incomplete
in subscription batch 3/4:
got 2813 resources, Resource Graph reports 2821.

Yesterday, the same discovery returned 4972 VMs
successfully.

Please investigate whether the current count
validation assumes a static Azure inventory across
multiple independent Resource Graph API calls.

We need to distinguish between:

1. Live resource creation and deletion.
2. Provisioning-state changes during discovery.
3. Pagination or cursor implementation issues.
4. Resource Graph result truncation.
5. Differences caused by deduplication.
6. Differences between count and listing predicates.

Review the existing search_all_resources pagination
implementation and _discover_resources_kql.

Provide a read-only diagnostic specifically for
the failed subscription batch, including:

- Count immediately before pagination
- Number of rows returned per page
- Unique resource ID count
- Duplicate resource ID count
- Cursor advancement validation
- Count immediately after pagination
- Bounded retry of the complete batch
- Comparison of resource IDs between attempts

Recommend a robust approach for handling dynamic
resource inventories without silently accepting
incomplete discovery.

Do not simply remove the count validation.
Do not introduce an arbitrary percentage tolerance.
Do not modify framework files yet.
Do not execute metrics ingestion.

Review only and provide the root cause analysis
and recommended solution.