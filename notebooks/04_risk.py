# Databricks notebook source
# MAGIC %md
# MAGIC #### Step 5 is the risk score.

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Cell 1: score every shipment

# COMMAND ----------

from pyspark.sql import functions as F

db = "workspace.delay_radar"
fact = spark.table(f"{db}.fact_shipment_delay").withColumn("ship_month", F.month("ship_date"))
done = fact.filter("actual_date IS NOT NULL")

# Late rate using ONLY shipments finished before this one was shipped
def past_rate(keys, name):
    daily = (done.groupBy(*keys, "actual_date")
             .agg(F.count("*").alias("n"), F.sum(F.col("is_delayed").cast("int")).alias("late")))
    return (fact.select("shipment_id", "ship_date", *keys)
            .join(daily, keys)
            .filter("actual_date < ship_date")
            .groupBy("shipment_id")
            .agg((F.sum("late") / F.sum("n")).alias(name)))

weather = (spark.table(f"{db}.silver_weather")
           .withColumnRenamed("weather_date", "ship_date"))

scored = (fact
    .join(past_rate(["supplier_id"], "supplier_rate"), "shipment_id", "left")
    .join(past_rate(["origin_port_id", "ship_month"], "port_rate"), "shipment_id", "left")
    .join(weather, ["origin_port_id", "destination_port_id", "ship_date"], "left")
    .fillna(0, ["supplier_rate", "port_rate", "storm_level"]))

r1 = F.col("supplier_rate") > 0.30
r2 = F.col("port_rate") > 0.30
r3 = F.col("storm_level") >= 7

scored = (scored
    .withColumn("risk_score", (F.lit(10) + F.when(r1, 35).otherwise(0)
        + F.when(r2, 20).otherwise(0) + F.when(r3, 30).otherwise(0)) / 100)
    .withColumn("reasons", F.concat_ws(", ",
        F.when(r1, "supplier often late"), F.when(r2, "port congested"), F.when(r3, "storm")))
    .withColumn("is_flagged", F.col("risk_score") >= 0.40)
    .withColumn("high_priority", F.col("shipment_value") >= 40000)
    .withColumn("value_at_risk", F.col("shipment_value") * F.col("risk_score")))

scored.write.mode("overwrite").saveAsTable(f"{db}.risk_scores")
print("scored:", scored.count())

# COMMAND ----------

# MAGIC %md
# MAGIC #### Cell 2: check the results

# COMMAND ----------

r = spark.table(f"{db}.risk_scores")
d = r.filter("actual_date IS NOT NULL")
hits = d.filter("is_flagged AND is_delayed").count()
print("precision:", round(hits / d.filter("is_flagged").count(), 2))
print("recall:", round(hits / d.filter("is_delayed").count(), 2))

o = r.filter("actual_date IS NULL")
print("open:", o.count(), "flagged:", o.filter("is_flagged").count())
print("value at risk:", round(o.agg(F.sum("value_at_risk")).first()[0]))