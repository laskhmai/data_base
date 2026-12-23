Perform a READ-ONLY performance analysis of our existing
Azure metrics historical backfill implementation.

Do not modify any files or execute any backfill.

Review the relevant implementation, including:

- collectors/azure/metrics/bronze.py
- collectors/azure/common.py
- core/pipeline.py
- core/delta_reader.py
- configs/azure.yaml
- Related authentication, API and Delta writing functions

Our current backfill requirement:

Provider: Azure
Services: Virtual Machines and PostgreSQL Flexible Servers
Historical period: 30 days

VM resources: 4,863
VM active configurations: 4

PostgreSQL resources: 840
PostgreSQL active configurations: 19

Estimated total records: 279,953,280
Resource-configuration-days: 1,062,360

Exclude App Service Plans.

Analyze the following:

1. Explain the complete current backfill execution flow.

2. Identify all sequential loops and parallel execution
   mechanisms, including actual worker counts.

3. Determine whether API requests are executed per resource,
   per metric, per aggregation or per day.

4. Calculate the expected number of Azure Monitor API
   requests based on the actual implementation.

5. Determine whether multiple metrics, aggregations,
   resources and historical days can be batched.

6. Analyze how frequently Spark actions, Delta reads,
   duplicate checks and Delta writes are performed.

7. Identify unnecessary Spark jobs and repeated operations.

8. Analyze driver memory consumption and potential
   out-of-memory risks at full scale.

9. Review authentication token reuse, API throttling,
   retry logic and failure recovery.

10. Review existing duplicate prevention and determine
    whether parallel execution could introduce duplicates.

11. Explain how backfill_chunk_days currently works
    and whether it reduces API requests.

12. Provide a realistic execution time estimation model
    for the current implementation, identifying any
    measurements required for an accurate estimate.

13. Recommend performance optimizations ranked by
    impact, implementation effort and risk.

14. Evaluate whether completing the entire 30-day
    backfill within 30 to 60 minutes is technically
    feasible and explain the required throughput.

Constraints:

- Do not modify any code.
- Do not execute API calls or write to any tables.
- Preserve the existing daily collection behavior.
- Preserve configuration-driven metric selection.
- Preserve duplicate prevention and restartability.
- Do not recommend dropping or truncating tables.
- Do not introduce unnecessary new files.
- Keep optimizations isolated to historical backfill.
- Reference exact filenames, functions and line numbers.
- Clearly distinguish verified findings from assumptions.

Provide the analysis and recommendations first.
Wait for my approval before implementing any changes.