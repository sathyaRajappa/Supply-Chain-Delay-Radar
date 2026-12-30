# Databricks notebook source
# MAGIC %md
# MAGIC #### Step 6 is live alerts

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Cell 1: simulate live events

# COMMAND ----------

import json, random, uuid
from datetime import datetime

db = "workspace.delay_radar"
folder = "/Volumes/workspace/delay_radar/raw/events"
dbutils.fs.mkdirs(folder)

ids = [r.shipment_id for r in spark.table(f"{db}.risk_scores")
       .filter("actual_date IS NULL AND high_priority").select("shipment_id").collect()]

events = [{"event_id": str(uuid.uuid4()), "shipment_id": i,
           "status": random.choice(["left port", "delayed at customs", "arrived"]),
           "event_time": datetime.now().isoformat()}
          for i in random.sample(ids, 20)]

with open(f"{folder}/events_{datetime.now():%H%M%S}.json", "w") as f:
    f.write("\n".join(json.dumps(e) for e in events))
print("events sent:", len(events))

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Cell 2: read only the new files

# COMMAND ----------

(spark.readStream
    .schema("event_id STRING, shipment_id STRING, status STRING, event_time TIMESTAMP")
    .json(folder)
    .writeStream
    .option("checkpointLocation", "/Volumes/workspace/delay_radar/raw/_checkpoints/events")
    .trigger(availableNow=True)
    .toTable(f"{db}.bronze_events")
    .awaitTermination())
print("total events:", spark.table(f"{db}.bronze_events").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Cell 3: create the alerts

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {db}.alerts AS
WITH latest AS (
  SELECT * FROM {db}.bronze_events
  QUALIFY row_number() OVER (PARTITION BY shipment_id ORDER BY event_time DESC) = 1
),
updated AS (
  SELECT r.shipment_id, r.customer_id, r.shipment_value, l.status, l.event_time,
         LEAST(r.risk_score + IF(l.status = 'delayed at customs', 0.20, 0), 1) AS new_score,
         concat_ws(', ', NULLIF(r.reasons, ''),
                   IF(l.status = 'delayed at customs', 'customs delay', NULL)) AS reasons
  FROM latest l JOIN {db}.risk_scores r USING (shipment_id)
  WHERE r.high_priority AND l.status <> 'arrived'
)
SELECT *, shipment_value * new_score AS value_at_risk
FROM updated WHERE new_score >= 0.40
""")
display(spark.table(f"{db}.alerts"))