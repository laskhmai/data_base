# Cell 8 - Check actual Silver table schema

silver_table = cfg["metrics_collection"]["silver_resources_table"]

print("Silver table:", silver_table)

silver_df = spark.table(silver_table)

silver_df.printSchema()
