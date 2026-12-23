We completed the live batch-level diagnostic in Databricks DEV.

Results:
Attempt 1: before=2515, listed=2517, after=2515
Attempt 2: before=2523, listed=2522, after=2522
Attempt 3: before=2520, listed=2519, after=2519

All three attempts:
- Zero duplicate rows
- Cursor validation passed
- No truncation detected
- No premature pagination termination

Between attempts 1 and 2:
1 resource disappeared and 6 appeared.

Between attempts 2 and 3:
9 resources disappeared and 6 appeared.

Disappeared resources were no longer found in
Resource Graph during targeted lookup.

Proceed with a minimal backfill-only implementation
that handles dynamic Azure inventory.

Requirements:
1. Preserve complete pagination and deduplication.
2. Implement bounded retries per failed batch.
3. Use distinct normalized resource IDs for validation.
4. Handle demonstrated inventory changes without
   requiring exact count equality across independent
   queries when changes can be reconciled.
5. Fail on actual pagination failures, truncation,
   or unexplained missing eligible resources.
6. Log discovery counts and discrepancies.
7. No hardcoded VM counts or percentage tolerances.
8. Keep daily collection and inventory behavior unchanged.
9. Preserve existing duplicate prevention and test tables.
10. Avoid unnecessary architectural changes.

Run offline mocked regression tests.

After implementation, provide a Databricks notebook
cell for a controlled three-day backfill of one VM
using Percentage CPU into metrics_2 and
pipeline_run_log_metrics_test.

Do not execute live ingestion yourself.