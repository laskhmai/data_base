Yes, please implement all five proposed fixes in the
Development folder using the existing framework.

1. Include granularity_iso in duplicate detection,
   along with all other required identity fields.

2. Correct partial failure handling, including HTTP
   401, 403, empty resource discovery and unexpected
   zero-row responses. Do not incorrectly mark failed
   or incomplete units as successful.

3. Implement a stable fallback config_id when it is
   missing. Ensure recovery works correctly across
   different metrics, aggregations, granularities
   and dates.

4. Add an optional resource_ids parameter for testing
   a single resource without affecting normal execution.
   Ensure a single-resource test does not mark the
   entire service or configuration as completed.

5. Implement appropriate throttling handling, honor
   Retry-After and support configurable date-range
   chunks for historical backfill.

Additional requirements:

- Keep the existing daily pipeline behaviour unchanged.
- Preserve all existing Bronze records.
- Ensure rerunning the same backfill does not introduce
  duplicate records.
- Consider concurrent writes and explain any remaining
  limitations.
- Keep the implementation simple and reusable.
- Do not change original_code or scheduled jobs.
- Do not create additional permanent files.

For offline functional testing, you may create one
temporary test file outside the project directory.
Run the mocked tests and delete that temporary file
after testing.

Test existing records, missing records, different
granularities, duplicate incoming rows, API failures,
interrupted execution, recovery and resource filtering.

Do not connect to Azure, Synapse or Databricks.
Do not execute live ingestion.
Do not commit or push anything.

After completing the changes, provide:
1. Modified files and line numbers.
2. Actual mocked test results.
3. Remaining risks.
4. Exact Databricks notebook commands for testing
   one PostgreSQL resource, one metric and one day.
5. Exact commands for the complete 30-day backfill.