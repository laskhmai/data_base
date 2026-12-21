We are migrating our existing Azure Synapse metrics
collection framework to Azure Databricks as part of
the Cloud 3.0 migration project.

Before starting development, I want to understand the
complete existing metrics implementation in Synapse.

Follow all the instructions defined in CLAUDE.md.

Use the existing authorized Synapse database connection
and perform the following read-only analysis.

1. Identify all services for which metrics are currently
   being collected.

2. Identify all metrics-related schemas, configuration
   tables, external tables, staging tables, final tables,
   views and stored procedures.

3. For each service, identify:
   - Service name
   - Resource type
   - Metric names
   - Total unique metric count
   - Active and inactive metrics
   - Collection frequency
   - Aggregation frequency
   - Source and destination tables
   - Latest available data timestamp
   - Available historical data range

4. Identify existing aggregation calculations such as
   MAX, MIN, AVG, SUM, P95, P99 and other calculations.

5. Verify whether metrics are aggregated hourly, daily,
   weekly or using rolling time windows.

6. Identify which stored procedures populate each
   metrics table and their upstream and downstream
   dependencies.

7. Provide a separate detailed end-to-end data flow
   for PostgreSQL metrics, including the exact table
   names, columns, stored procedures and calculations.

8. Distinguish between configured metrics and metrics
   that are actually receiving data.

9. Provide a consolidated service-wise summary in a
   readable table format.

Use metadata queries and targeted SELECT queries.
Avoid unnecessary full-table scans on large tables.

Update metrics_analysis.py with reusable functions
and document all verified findings in README.md.

Do not create additional files.
Do not modify any database objects or data.
Do not execute stored procedures or trigger pipelines.
Do not access Databricks at this stage.
Do not develop any migration or Silver layer code yet.

Clearly highlight anything that cannot be verified
instead of making assumptions.