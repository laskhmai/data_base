We have confirmed an important optimization opportunity
during our controlled 30-day historical backfill testing.

Actual test results:

Requested backfill:
2026-11-23 through 2026-12-22

Selected VM creation timestamp:
2026-12-17T23:29:36 UTC

First available Azure metric:
2026-12-17T23:30:00 UTC

Total configuration-day units: 120
Partial units: 96
Test units: 24
Total available records: 5784
Duplicate groups: 0
Null values: 0

All 96 partial units correspond to dates before
the VM was created.

Please include the following in your ongoing
performance analysis:

1. Investigate retrieving resource creation timestamps
   through existing Azure Resource Graph discovery
   for both Virtual Machines and PostgreSQL Flexible
   Servers.

2. Verify the appropriate creation timestamp property
   separately for each resource type.

3. Avoid additional per-resource ARM API requests
   wherever possible.

4. Design resource-level historical eligibility using:

   effective_start_date =
       max(requested_start_date, resource_creation_date)

5. Skip dates before verified resource creation.

6. Preserve collection for the resource creation day,
   including partial-day metrics.

7. If creation metadata is unavailable, retain the
   full requested historical window.

8. Account for resource deletion and recreation
   under the same resource ID.

9. Preserve genuine API failures, authentication
   failures and unexpected missing-data detection.

10. Do not classify every empty response as successful.

11. Ensure one resource's historical availability
    does not incorrectly determine the status of
    an entire multi-resource batch.

12. Preserve existing duplicate prevention,
    restartability and daily collection behavior.

13. Estimate performance improvements and identify
    necessary unit tests.

Do not modify any files yet.
Provide findings and proposed changes first.