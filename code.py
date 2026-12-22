One important clarification from the original framework
owner

She explained that metrics collection should be
independent of inventory pipeline availability.

If inventory tables stop updating, metrics collection
should continue by discovering resources through KQL
using the service_type, without depending on the
inventory pipeline.

This is an existing architectural requirement.

Based on your previous analysis, the daily metrics
collector and the newly implemented backfill collector
have different Silver freshness and KQL fallback logic.

Please investigate the following:

1. Why does the backfill implementation behave
   differently from the original daily resource
   discovery logic?

2. Can we reuse the existing resource discovery
   functionality for backfill instead of maintaining
   separate discovery logic?

3. If Silver inventory stops updating, how can
   historical backfill continue using KQL discovery?

4. How can we support the actual DEV Silver schema
   without losing the original inventory-independent
   behavior?

5. How can we ensure complete KQL pagination and
   dynamically discover all eligible resources
   without hardcoding resource counts?

6. Can we discover eligible resources once and reuse
   them across the requested historical date range?

7. Identify the minimum changes needed to preserve
   the original architecture, while supporting
   historical backfill and duplicate prevention.

Please review only. Do not modify any code yet.
