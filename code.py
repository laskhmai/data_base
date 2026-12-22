Proceed with Option A — KQL-only resource discovery
for the historical backfill.

This decision is based on our one-time historical
backfill requirement and the original framework owner's
requirement that metrics collection should remain
independent of inventory pipeline availability.

Implementation requirements:

1. Limit changes to the existing Development folder
   and backfill-specific functionality.

2. Replace the Silver resource discovery block in
   _backfill_resources with direct Azure Resource
   Graph KQL discovery.

3. Reuse the existing search_all_resources helper
   from common.py after verifying its pagination
   and termination logic.

4. Reuse existing authentication and subscription
   discovery functionality.

5. Use the existing configurable subscription batch
   size. Do not hardcode subscription counts,
   resource counts or resource IDs.

6. Ensure complete pagination, including multiple
   pages, exact page-size boundaries and duplicate
   IDs across subscription batches.

7. Discover currently existing, eligible Azure
   resources once per service type per run.
   Cache and reuse them across all historical dates
   and metric configurations.

8. Support both:
   Microsoft.Compute/virtualMachines
   Microsoft.DBforPostgreSQL/flexibleServers

9. Preserve resource metadata, including:
   resource_id
   resource_name
   resource_type
   resource_group
   subscription_id
   location

10. Validate the resource type against the configured
    supported service types before constructing KQL.

11. Preserve optional resource_ids and metric_names
    filtering for controlled testing.

12. If discovery fails or pagination is incomplete,
    do not continue with a partial resource list.
    Report a clear failure.

13. Log the following:
    - Resource discovery source
    - Subscription count
    - Subscription batch count
    - Pages retrieved
    - Total discovered resources
    - Unique resource count
    - Resource count after optional filtering

14. Preserve all existing backfill functionality:
    - Configurable historical days
    - Explicit start and end dates
    - Completed UTC days only
    - Duplicate prevention
    - Retry and throttling handling
    - Chunking
    - Partial failure handling
    - Interrupted-run recovery

15. Do not modify the existing daily pipeline,
    daily KQL fallback, inventory pipeline,
    Silver transformation or original_code folder.

16. Preserve the existing test destinations:
    metrics_2
    pipeline_run_log_metrics_test

17. Keep changes minimal. Prefer modifying
    collectors/azure/metrics/bronze.py only.
    Reuse existing helpers wherever possible.

18. Run offline mocked tests covering:
    - Multi-page discovery
    - Multiple subscription batches
    - Duplicate resource IDs
    - Empty discovery
    - Pagination failure
    - Single-resource filtering
    - Resource metadata mapping
    - Historical date calculation
    - Duplicate prevention on rerun
    - Daily pipeline regression

19. Provide a read-only Databricks notebook validation
    cell using the actual updated resource discovery
    logic for both services, without calling Azure
    Monitor metrics or writing to Delta tables.

20. Provide a separate notebook cell for a controlled
    three-day backfill of one VM and Percentage CPU.

Do not execute live Azure calls or ingestion locally.
Do not commit, push or deploy.
Do not create unnecessary permanent files.

After implementation, provide:
- Modified files and exact changes
- Test results
- Remaining risks
- Files to replace in my personal Databricks workspace

Clearly distinguish mocked tests from live validation.
