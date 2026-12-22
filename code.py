# Cell 4 - Verify updated KQL backfill code

import inspect
from collectors.azure.metrics import bronze

print("Loaded file:", bronze.__file__)

source = inspect.getsource(
    bronze.AzureMetricsCollector._backfill_resources
)

print("Updated KQL discovery available:",
      "_discover_resources_kql" in source)

print("Paginated helper available:",
      hasattr(bronze, "search_all_resources"))

print("Updated backfill resource loading logic:")
print(source)
