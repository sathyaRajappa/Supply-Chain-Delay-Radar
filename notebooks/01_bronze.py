# Databricks notebook source
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.delay_radar")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.delay_radar.raw")
print("done")

# COMMAND ----------

# MAGIC %md
# MAGIC ### NEW CHELL TO CHECK

# COMMAND ----------

display(dbutils.fs.ls("/Volumes/workspace/delay_radar/raw"))

# COMMAND ----------

# MAGIC %md
# MAGIC #### EACH CSV FILE AND SAVES TABLE

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, col

path = "/Volumes/workspace/delay_radar/raw"
files = ["shipments", "customers", "suppliers",
         "supplier_rating_updates", "ports", "weather"]

for name in files:
    df = (spark.read.option("header", True).csv(f"{path}/{name}.csv")
          .withColumn("source_file", col("_metadata.file_path"))
          .withColumn("ingested_at", current_timestamp()))
    df.write.mode("overwrite").saveAsTable(f"workspace.delay_radar.bronze_{name}")
    print(f"bronze_{name}: {df.count()} rows")