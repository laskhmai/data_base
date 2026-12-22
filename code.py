Our current requirement is a one-time historical backfill
of the last 30 completed days of metrics for Azure PostgreSQL
Flexible Servers and Virtual Machines.

Reuse the existing framework under the Development folder
and make only the minimum necessary changes.

Requirements:
- Load all configured metrics for both services into the
  existing Bronze metrics table.
- Preserve existing records and prevent duplicates.
- If data already exists, insert only missing data points.
- Preserve existing aggregations and granularities.
- Make the backfill days configurable, initially 30.
- Reuse existing authentication, inventory, KQL fallback
  and Azure Monitor API functionality.
- Do not change Neeraja's existing scheduled pipeline.
- Do not create unnecessary scripts or files.
- Do not modify original_code.
- Silver aggregation is out of scope for now.

Implement the changes only in the Development folder.

Once completed, explain exactly which files and lines
were modified and how to manually run the backfill
from my personal Databricks notebook.

Do not execute any ingestion, connect to Azure or
Databricks, commit or push anything.