Before implementing any changes, I want to understand
the complete existing inventory and metrics data flow.

Please trace the actual code and explain:

1. How is Azure inventory collected using Azure
   Resource Graph and KQL?

2. Which Bronze table receives inventory data?

3. How is the Silver resources table populated?
   Is it populated by our existing inventory framework
   or another upstream pipeline?

4. How does the metrics collector read Silver resources?

5. Under exactly what conditions does the metrics
   collector use KQL fallback?

6. If Silver contains only partial resources, does the
   framework compare against KQL or use only Silver?

7. Our actual DEV Silver table contains resource_id,
   resource_name, resource_type, resource_group_name
   and is_deleted (boolean).

   It does not contain id, name, type or _ingest_date.

   Explain exactly how these columns are mapped before
   calling Azure Monitor API.

8. Explain why our execution successfully loaded
   32,639 Silver VM rows but failed to match an exact
   resource_id that exists in Silver.

Trace the actual functions with filenames and line
numbers from inventory collection to metrics ingestion.

Explain in simple language.

Review only. Do not modify any files or execute ingestion.
