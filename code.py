# Cell 6 - Check whether selected VM exists in Silver

from pyspark.sql import functions as F

silver_table = cfg["metrics_collection"]["silver_resources_table"]

print("Silver table:", silver_table)

silver_df = spark.table(silver_table)

print("Available columns:", silver_df.columns)

if "resource_id" in silver_df.columns:

    exact_match = silver_df.filter(
        F.col("resource_id") == RID
    ).count()

    normalized_match = silver_df.filter(
        F.lower(F.trim(F.col("resource_id"))) ==
        RID.strip().lower()
    ).count()

    print("Exact matches:", exact_match)
    print("Case-insensitive matches:", normalized_match)

else:
    print("Resource ID column needs verification")