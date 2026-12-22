# Cell 7 - Investigate selected VM status

from pyspark.sql import functions as F

selected_vm = silver_df.filter(
    F.col("resource_id") == RID
)

display(
    selected_vm.select(
        "resource_name",
        "resource_type",
        "is_deleted",
        "first_seen_est",
        "verified_est",
        "location",
        "subscription_name"
    )
)