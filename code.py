%python

# STEP 1 - Inspect existing metrics configuration
# Read-only operation

from pyspark.sql import functions as F

spark.sql("""
USE CATALOG corporate_information_technology_raw_dev_000
""")

SCHEMA = "corporate_information_technology_raw_dev_000.cldcostop"

config_df = spark.table(f"{SCHEMA}.metrics_config")

print("========== METRICS CONFIG SCHEMA ==========")

config_df.printSchema()

print("\n========== COLUMN NAMES ==========")

for column in config_df.columns:
    print(column)

print("\n========== TOTAL CONFIGURATIONS ==========")

print("Total records:", config_df.count())

print("\n========== ALL CONFIGURATIONS ==========")

display(config_df)
