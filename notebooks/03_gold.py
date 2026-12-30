# Databricks notebook source
# MAGIC %md
# MAGIC #### Step 4 is Gold: the star schema

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Cell 1: dimension tables

# COMMAND ----------

from pyspark.sql import functions as F, Window

db = "workspace.delay_radar"
t = lambda name: spark.table(f"{db}.{name}")
save = lambda df, name: df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{db}.{name}")

# Supplier with history (SCD Type 2)
first = t("silver_suppliers").select("supplier_id", "supplier_name", "country", "rating",
        F.to_date(F.lit("2025-01-01")).alias("valid_from"))
changes = (t("silver_supplier_rating_updates")
    .join(first.select("supplier_id", "supplier_name", "country"), "supplier_id")
    .select("supplier_id", "supplier_name", "country",
            F.col("new_rating").alias("rating"), F.col("change_date").alias("valid_from")))

w = Window.partitionBy("supplier_id").orderBy("valid_from")
dim_supplier = (first.unionByName(changes)
    .withColumn("next_from", F.lead("valid_from").over(w))
    .withColumn("valid_to", F.coalesce(F.date_sub("next_from", 1), F.to_date(F.lit("9999-12-31"))))
    .withColumn("is_current", F.col("next_from").isNull())
    .drop("next_from")
    .withColumn("supplier_key", F.row_number().over(Window.orderBy("supplier_id", "valid_from"))))
save(dim_supplier, "dim_supplier")

save(t("silver_ports"), "dim_port")
save(t("silver_customers").drop("email"), "dim_customer")   # protect personal data
save(t("silver_shipments").select("origin_port_id", "destination_port_id").distinct()
     .withColumn("route_id", F.concat_ws("-", "origin_port_id", "destination_port_id")), "dim_route")
save(spark.sql("SELECT explode(sequence(DATE'2025-01-01', DATE'2027-01-31')) AS date")
     .withColumn("year", F.year("date")).withColumn("month", F.month("date"))
     .withColumn("month_name", F.date_format("date", "MMMM")), "dim_date")
print("dimensions done")

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Cell 2: fact table

# COMMAND ----------

s = t("silver_shipments").alias("s")
d = t("dim_supplier").alias("d")

fact = (s.join(d, (F.col("s.supplier_id") == F.col("d.supplier_id")) &
                  F.col("s.ship_date").between(F.col("d.valid_from"), F.col("d.valid_to")), "left")
    .select("s.*", "d.supplier_key")
    .withColumn("route_id", F.concat_ws("-", "origin_port_id", "destination_port_id"))
    .withColumn("delay_days", F.greatest(F.datediff("actual_date", "promised_date"), F.lit(0)))
    .withColumn("delay_days", F.when(F.col("actual_date").isNotNull(), F.col("delay_days")))
    .withColumn("is_delayed", F.when(F.col("actual_date").isNotNull(), F.col("delay_days") > 0)))

save(fact, "fact_shipment_delay")
print("fact:", fact.count())
print("supplier rows:", t("dim_supplier").count())