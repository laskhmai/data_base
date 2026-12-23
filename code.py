# Cell 12 - Read existing metrics configuration

from pyspark.sql import functions as F

config_df = spark.table(f"{CAT}.metrics_config")

print("Metrics configuration schema:")
config_df.printSchema()

print("Total configuration records:", config_df.count())

display(config_df)