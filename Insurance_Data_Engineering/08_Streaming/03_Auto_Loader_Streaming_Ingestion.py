# Databricks notebook source
# MAGIC %md
# MAGIC Step 1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T

print("Auto Loader implementation started")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 2 – Configure the existing project paths

# COMMAND ----------

SOURCE_DIR = "dbfs:/Volumes/insurance_dev/landing/incoming_files/streaming/payment"

SCHEMA_LOCATION = "/Volumes/insurance_dev/operations/checkpoints/fwd_insurance/streaming/schema/premium_payment_events"

CHECKPOINT_LOCATION = "/Volumes/insurance_dev/operations/checkpoints/fwd_insurance/streaming/checkpoints/premium_payment_events"

TARGET_TABLE = (
    "insurance_dev.bronze.premium_payment_events_raw"
)

QUERY_NAME = "fwd_premium_payment_autoloader"

# COMMAND ----------

# MAGIC %md
# MAGIC Validate the configuration:

# COMMAND ----------

config = {
    "SOURCE_DIR": SOURCE_DIR,
    "SCHEMA_LOCATION": SCHEMA_LOCATION,
    "CHECKPOINT_LOCATION": CHECKPOINT_LOCATION
}

for key, value in config.items():

    if value.startswith("<PASTE_"):
        raise ValueError(
            f"Please provide the actual {key} from Step 56"
        )

    print(key, "=", value)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 3 – Validate the source directory

# COMMAND ----------

source_files = dbutils.fs.ls(SOURCE_DIR)

print("Source directory contents:")

for file in source_files:
    print(file.path)

# COMMAND ----------

# MAGIC %md
# MAGIC Count JSONL files:

# COMMAND ----------

jsonl_files = [
    file.path
    for file in source_files
    if file.path.lower().endswith(".jsonl")
]

print("JSONL files found:", len(jsonl_files))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 4 – Define the payment-event schema

# COMMAND ----------

payment_schema = T.StructType([

    T.StructField(
        "event_id",
        T.StringType(),
        True
    ),

    T.StructField(
        "event_time",
        T.StringType(),
        True
    ),

    T.StructField(
        "payment_id",
        T.LongType(),
        True
    ),

    T.StructField(
        "policy_id",
        T.LongType(),
        True
    ),

    T.StructField(
        "schedule_id",
        T.LongType(),
        True
    ),

    T.StructField(
        "amount",
        T.LongType(),
        True
    ),

    T.StructField(
        "currency",
        T.StringType(),
        True
    ),

    T.StructField(
        "payment_date",
        T.StringType(),
        True
    ),

    T.StructField(
        "updated_at",
        T.StringType(),
        True
    ),

    T.StructField(
        "_corrupt_record",
        T.StringType(),
        True
    )
])

print("Payment event schema created")

payment_schema.simpleString()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 5 – Create the Auto Loader streaming DataFrame

# COMMAND ----------

payment_stream = (

    spark.readStream

    .format("cloudFiles")

    .option(
        "cloudFiles.format",
        "json"
    )

    .option(
        "cloudFiles.schemaLocation",
        SCHEMA_LOCATION
    )

    .option(
        "cloudFiles.schemaEvolutionMode",
        "failOnNewColumns"
    )

    .option(
        "columnNameOfCorruptRecord",
        "_corrupt_record"
    )

    .schema(payment_schema)

    .load(SOURCE_DIR)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check the streaming DataFrame:

# COMMAND ----------

print("Streaming schema:")

payment_stream.printSchema()

print(
    "Is streaming:",
    payment_stream.isStreaming
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6 – Add ingestion metadata

# COMMAND ----------

payment_stream_with_metadata = (

    payment_stream

    .withColumn(
        "_source_file",
        F.col("_metadata.file_path")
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
# MAGIC Check schema:

# COMMAND ----------

payment_stream_with_metadata.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7 – Validate the Bronze target

# COMMAND ----------

print("Checking Bronze target table")

if spark.catalog.tableExists(TARGET_TABLE):

    print("Bronze table already exists")

    spark.table(TARGET_TABLE).printSchema()

else:

    print(
        "Bronze table does not exist yet. "
        "It will be created by the streaming write."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8 – Start Auto Loader ingestion

# COMMAND ----------

active_query_names = [
    q.name for q in spark.streams.active
]

if QUERY_NAME in active_query_names:

    raise RuntimeError(
        "This Auto Loader query is already running."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Start the stream:

# COMMAND ----------

query = (

    payment_stream_with_metadata

    .writeStream

    .format("delta")

    .outputMode("append")

    .option(
        "checkpointLocation",
        CHECKPOINT_LOCATION
    )

    .queryName(QUERY_NAME)

    .trigger(
        availableNow=True
    )

    .toTable(TARGET_TABLE)
)

print("Auto Loader streaming query started")

print("Query name:", query.name)

print("Is active:", query.isActive)

# COMMAND ----------

display(spark.table(TARGET_TABLE))

# COMMAND ----------

# MAGIC %md
# MAGIC Expected output:
# MAGIC
# MAGIC Auto Loader streaming query started
# MAGIC
# MAGIC Query name: fwd_premium_payment_autoloader
# MAGIC
# MAGIC Is active: True

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9 – Monitor the streaming query

# COMMAND ----------

print("Query status:")
print(query.status)

print("Query active:")
print(query.isActive)

# COMMAND ----------

# MAGIC %md
# MAGIC Check the last processing progress:

# COMMAND ----------

progress = query.lastProgress

if progress is not None:

    print("Batch ID:", progress.get("batchId"))

    print(
        "Input rows:",
        progress.get("numInputRows")
    )

    print(
        "Processing time:",
        progress.get("durationMs")
    )

else:

    print("Waiting for the first micro-batch")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10 – Validate Bronze records

# COMMAND ----------

bronze_df = spark.table(TARGET_TABLE)

print("Bronze table schema:")

bronze_df.printSchema()

print("Bronze record count:")

bronze_df.select(
    F.count("*").alias("total_records")
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC View records:

# COMMAND ----------

display(
    bronze_df.orderBy(
        F.col("_ingestion_timestamp").desc()
    ).limit(20)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11 – Validate source-file tracking

# COMMAND ----------

display(
    bronze_df.groupBy("_source_file")
    .agg(
        F.count("*").alias("records_ingested")
    )
    .orderBy(F.desc("records_ingested"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12 – Stop the query safely

# COMMAND ----------

query.stop()

print("Streaming query stopped")

print("Is active:", query.isActive)

# COMMAND ----------

# MAGIC %md
# MAGIC 4. AvailableNow versus continuous streaming
# MAGIC
# MAGIC 5. Step 57 troubleshooting