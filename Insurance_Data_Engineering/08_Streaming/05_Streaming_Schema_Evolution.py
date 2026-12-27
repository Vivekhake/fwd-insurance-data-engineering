# Databricks notebook source
# MAGIC %md
# MAGIC 3. Understand the sample input
# MAGIC
# MAGIC
# MAGIC Original file – payment_batch_01.jsonl

# COMMAND ----------

{"payment_id":963,"policy_id":101,"schedule_id":1003,"amount":5000,"currency":"SGD","payment_date":"2026-12-25","updated_at":"2026-12-25T03:45:00Z"}

{"payment_id":964,"policy_id":102,"schedule_id":1004,"amount":3000,"currency":"SGD","payment_date":"2026-12-25","updated_at":"2026-12-25T03:46:00Z"}

# COMMAND ----------

# MAGIC %md
# MAGIC New file – payment_batch_02.jsonl

# COMMAND ----------

{"payment_id":965,"policy_id":103,"schedule_id":1005,"amount":2500,"currency":"SGD","payment_date":"2026-12-25","updated_at":"2026-12-25T03:47:00Z","payment_method":"UPI"}

{"payment_id":966,"policy_id":104,"schedule_id":1006,"amount":4000,"currency":"SGD","payment_date":"2026-12-25","updated_at":"2026-12-25T03:48:00Z","payment_method":"CARD"}

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Complete practical implementation – cell by cell
# MAGIC
# MAGIC
# MAGIC Cell 1 – Import PySpark libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 2 – Configure project variables

# COMMAND ----------

CATALOG = "insurance_dev"

BRONZE_SCHEMA = "bronze"

SOURCE_PATH = "dbfs:/Volumes/insurance_dev/landing/incoming_files/streaming/payment"

SCHEMA_PATH = "/Volumes/insurance_dev/operations/checkpoints/fwd_insurance/streaming/schema/premium_payment_events"

CHECKPOINT_PATH = "/Volumes/insurance_dev/operations/checkpoints/fwd_insurance/streaming/checkpoints/premium_payment_events"

TARGET_TABLE = (
    "insurance_dev.bronze.premium_payment_events_raw"
)

print("Catalog:", CATALOG)
print("Bronze schema:", BRONZE_SCHEMA)
print("Target table:", TARGET_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 3 – Validate the source and storage paths

# COMMAND ----------

print("Checking source path...")

display(dbutils.fs.ls(SOURCE_PATH))

print("Checking schema location...")

display(dbutils.fs.ls(SCHEMA_PATH))

print("Checking checkpoint location...")

display(dbutils.fs.ls(CHECKPOINT_PATH))

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 4 – Check the existing Bronze table

# COMMAND ----------

table_name = "insurance_dev.bronze.premium_payment_events_raw"

if spark.catalog.tableExists(table_name):
    print("Bronze table already exists")

    spark.table(table_name).printSchema()

    display(
        spark.table(table_name).limit(5)
    )
else:
    print("Bronze table does not exist yet.")
    print("It can be created by the streaming write.")

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 5 – Configure Auto Loader

# COMMAND ----------

payment_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", SCHEMA_PATH)
    .option(
        "cloudFiles.schemaEvolutionMode",
        "addNewColumns"
    )
    .option(
        "cloudFiles.inferColumnTypes",
        "true"
    )
    .option(
        "cloudFiles.rescuedDataColumn",
        "_rescued_data"
    )
    .load(SOURCE_PATH)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 6 – Inspect the detected schema

# COMMAND ----------

payment_stream.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Initially, you may see:
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 7 – Add Bronze ingestion metadata

# COMMAND ----------

bronze_stream = (
    payment_stream
    .withColumn(
        "_source_system",
        F.lit("FWD_INSURANCE")
    )
    .withColumn(
        "_ingestion_timestamp",
        F.current_timestamp()
    )
    .withColumn(
        "_ingestion_date",
        F.current_date()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 8 – Write the streaming data to Bronze

# COMMAND ----------

query = (
    bronze_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        CHECKPOINT_PATH
    )
    .option(
        "mergeSchema",
        "true"
    )
    .trigger(availableNow=True)
    .toTable(TARGET_TABLE)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 9 – Wait for the streaming query to finish

# COMMAND ----------

query.awaitTermination()

print("Streaming query completed.")

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Validate the final Bronze table
# MAGIC
# MAGIC Cell 10 – Check table schema

# COMMAND ----------

bronze_df = spark.table(TARGET_TABLE)

bronze_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Look for:
# MAGIC
# MAGIC
# MAGIC payment_method: string

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 11 – Display payment records

# COMMAND ----------

display(
    bronze_df
    .select(
        "payment_id",
        "policy_id",
        "amount",
        "currency",
        "payment_method",
        "_ingestion_timestamp"
    )
    .orderBy("payment_id")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 12 – Validate new column values

# COMMAND ----------

display(
    bronze_df.groupBy("payment_method")
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 13 – Check for rescued records

# COMMAND ----------

display(
    bronze_df
    .filter(F.col("_rescued_data").isNotNull())
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 14 – Check duplicate payment IDs

# COMMAND ----------

display(
    bronze_df
    .groupBy("payment_id")
    .count()
    .filter(F.col("count") > 1)
)

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Production test – simulate a new column

# COMMAND ----------

# MAGIC %md
# MAGIC Test A – Initial schema
# MAGIC
# MAGIC
# MAGIC Create a test JSONL file:

# COMMAND ----------

{"payment_id":7001,"policy_id":201,"amount":1000,"currency":"SGD"}
{"payment_id":7002,"policy_id":202,"amount":2000,"currency":"SGD"}

# COMMAND ----------

# MAGIC %md
# MAGIC Expected initial schema:
# MAGIC
# MAGIC payment_id
# MAGIC
# MAGIC policy_id
# MAGIC
# MAGIC amount
# MAGIC
# MAGIC currency

# COMMAND ----------

# MAGIC %md
# MAGIC Test B – Introduce a new column
# MAGIC
# MAGIC
# MAGIC Add another file to the separate test input folder:

# COMMAND ----------

{"payment_id":7003,"policy_id":203,"amount":3000,"currency":"SGD","payment_method":"UPI"}

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Important correction before running Cell 3

# COMMAND ----------

# Verify source folder
display(dbutils.fs.ls(SOURCE_PATH))

# Create storage directories if they do not exist
dbutils.fs.mkdirs(SCHEMA_PATH)
dbutils.fs.mkdirs(CHECKPOINT_PATH)

print("Schema and checkpoint directories are ready.")