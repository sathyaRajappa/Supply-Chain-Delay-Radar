# Databricks notebook source
# MAGIC %md
# MAGIC #### Step 3 is Silver: cleaning the data.

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Cell 1: clean the shipments

# COMMAND ----------

from pyspark.sql import functions as F

db = "workspace.delay_radar"
raw = spark.table(f"{db}.bronze_shipments").drop("source_file", "ingested_at")

def fix_date(c):
    return F.to_date(F.expr(
        f"coalesce(try_to_timestamp({c}, 'yyyy-MM-dd'), try_to_timestamp({c}, 'dd/MM/yyyy'))"))

df = (raw.dropDuplicates()
      .withColumn("ship_date", fix_date("ship_date"))
      .withColumn("promised_date", fix_date("promised_date"))
      .withColumn("actual_date", fix_date("actual_date"))
      .withColumn("shipment_value", F.col("shipment_value").cast("int")))

df = df.withColumn("reject_reason",
      F.when(F.col("shipment_id").isNull(), "missing shipment_id")
       .when(F.col("shipment_value") < 0, "negative value"))

good = df.filter("reject_reason IS NULL").drop("reject_reason")
bad = df.filter("reject_reason IS NOT NULL")

good.write.mode("overwrite").saveAsTable(f"{db}.silver_shipments")
bad.write.mode("overwrite").saveAsTable(f"{db}.quarantine_shipments")
print("good:", good.count(), "bad:", bad.count())

# COMMAND ----------

# MAGIC %md
# MAGIC #### Cell 2: clean the other tables

# COMMAND ----------

def load(name):
    return (spark.table(f"{db}.bronze_{name}")
            .drop("source_file", "ingested_at").dropDuplicates())

def save(df, name):
    df.write.mode("overwrite").saveAsTable(f"{db}.silver_{name}")
    print(name, df.count())

c = F.upper(F.trim("country"))
suppliers = (load("suppliers")
    .withColumn("country", F.when(c.isin("CHINA", "CHN"), "China")
        .when(c == "INDIA", "India")
        .when(c.isin("USA", "U.S.A", "UNITED STATES"), "USA")
        .otherwise(F.trim("country")))
    .withColumn("rating", F.col("rating").cast("int")))

save(suppliers, "suppliers")
save(load("customers"), "customers")
save(load("ports").withColumn("avg_waiting_days", F.col("avg_waiting_days").cast("int")), "ports")
save(load("supplier_rating_updates")
     .withColumn("new_rating", F.col("new_rating").cast("int"))
     .withColumn("change_date", F.to_date("change_date")), "supplier_rating_updates")
save(load("weather")
     .withColumn("weather_date", F.to_date("weather_date"))
     .withColumn("storm_level", F.col("storm_level").cast("int")), "weather")