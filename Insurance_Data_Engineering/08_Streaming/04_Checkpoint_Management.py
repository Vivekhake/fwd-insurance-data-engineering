# Databricks notebook source
# MAGIC %md
# MAGIC 4. Complete practical implementation
# MAGIC
# MAGIC
# MAGIC Step 1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T

print("Step 58 - Checkpoint Management")
print("Libraries imported successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 2 – Configure existing project paths
# MAGIC
# MAGIC
# MAGIC Use the actual paths you verified in Step 56 and used in Step 57.

# COMMAND ----------

CATALOG = "insurance_dev"

SOURCE_DIR = "dbfs:/Volumes/insurance_dev/landing/incoming_files/streaming/payment"

SCHEMA_LOCATION = "/Volumes/insurance_dev/operations/checkpoints/fwd_insurance/streaming/schema/premium_payment_events"

CHECKPOINT_LOCATION = "/Volumes/insurance_dev/operations/checkpoints/fwd_insurance/streaming/checkpoints/premium_payment_events"

TARGET_TABLE = (
    "insurance_dev.bronze.premium_payment_events_raw"
)

QUERY_NAME = "fwd_premium_payment_autoloader"

# COMMAND ----------

# MAGIC %md
# MAGIC Validate:

# COMMAND ----------

required_paths = {
    "SOURCE_DIR": SOURCE_DIR,
    "SCHEMA_LOCATION": SCHEMA_LOCATION,
    "CHECKPOINT_LOCATION": CHECKPOINT_LOCATION
}

for name, path in required_paths.items():

    if path.startswith("<YOUR_"):
        raise ValueError(
            f"Replace {name} with its actual Step 56 value."
        )

    print(name, ":", path)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 3 – Validate checkpoint and schema locations

# COMMAND ----------

schema_path = SCHEMA_LOCATION.rstrip("/")
checkpoint_path = CHECKPOINT_LOCATION.rstrip("/")

if schema_path == checkpoint_path:
    raise ValueError(
        "Schema and checkpoint locations must be different."
    )

if (
    schema_path.startswith(checkpoint_path + "/")
    or checkpoint_path.startswith(schema_path + "/")
):
    raise ValueError(
        "Schema and checkpoint locations must not overlap."
    )

print("Schema location:", schema_path)
print("Checkpoint location:", checkpoint_path)
print("Location validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 4 – Check whether the checkpoint exists

# COMMAND ----------

try:

    checkpoint_items = dbutils.fs.ls(
        CHECKPOINT_LOCATION
    )

    print("Checkpoint directory exists")

    for item in checkpoint_items:
        print(
            item.name,
            item.path,
            item.size
        )

except Exception as e:

    print("Checkpoint directory could not be listed.")
    print("Reason:", str(e))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 5 – Monitor active streaming queries

# COMMAND ----------

active_queries = spark.streams.active

print("Total active streaming queries:", len(active_queries))

for q in active_queries:

    print("--------------------------------")

    print("Query name:", q.name)
    print("Query ID:", q.id)
    print("Run ID:", q.runId)
    print("Active:", q.isActive)
    print("Status:", q.status)

# COMMAND ----------

# MAGIC %md
# MAGIC Find our FWD payment query:

# COMMAND ----------

payment_query = next(
    (
        q for q in spark.streams.active
        if q.name == QUERY_NAME
    ),
    None
)

if payment_query is not None:
    print("FWD payment streaming query is running.")
else:
    print("FWD payment streaming query is not active.")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6 – Read the last streaming progress

# COMMAND ----------

if payment_query is not None:

    progress = payment_query.lastProgress

    if progress is not None:

        print("Batch ID:", progress.get("batchId"))

        print(
            "Input records:",
            progress.get("numInputRows")
        )

        print(
            "Processing time:",
            progress.get("durationMs")
        )

    else:
        print("Waiting for the first completed micro-batch.")

else:
    print("No active payment query to monitor.")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7 – Capture the Bronze table record count

# COMMAND ----------

if spark.catalog.tableExists(TARGET_TABLE):

    bronze_count_before = (
        spark.table(TARGET_TABLE).count()
    )

    print(
        "Bronze records before restart:",
        bronze_count_before
    )

else:

    raise ValueError(
        "Bronze target table does not exist. "
        "Complete Step 57 ingestion first."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8 – Stop the existing query safely

# COMMAND ----------

payment_query = next(
    (
        q for q in spark.streams.active
        if q.name == QUERY_NAME
    ),
    None
)

if payment_query is None:

    print("No active query found.")

else:

    print("Stopping query:", payment_query.name)

    payment_query.stop()

    print("Query stopped:", not payment_query.isActive)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9 – Recreate the streaming DataFrame

# COMMAND ----------

payment_schema = T.StructType([

    T.StructField("event_id", T.StringType(), True),

    T.StructField("event_time", T.StringType(), True),

    T.StructField("payment_id", T.LongType(), True),

    T.StructField("policy_id", T.LongType(), True),

    T.StructField("schedule_id", T.LongType(), True),

    T.StructField("amount", T.LongType(), True),

    T.StructField("currency", T.StringType(), True),

    T.StructField("payment_date", T.StringType(), True),

    T.StructField("updated_at", T.StringType(), True),

    T.StructField("_corrupt_record", T.StringType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC Create the Auto Loader stream:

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
# MAGIC Add metadata:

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
# MAGIC Step 10 – Restart using the same checkpoint

# COMMAND ----------

existing_query = next(
    (
        q for q in spark.streams.active
        if q.name == QUERY_NAME
    ),
    None
)

if existing_query is not None:

    print("Query is already running.")
    print("Do not start another query with this checkpoint.")

else:

    recovered_query = (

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

    print("Streaming query restarted.")
    print("Query name:", recovered_query.name)
    print("Query active:", recovered_query.isActive)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11 – Validate recovery

# COMMAND ----------

import time

time.sleep(10)

recovered_query = next(
    (
        q for q in spark.streams.active
        if q.name == QUERY_NAME
    ),
    None
)

if recovered_query is not None:

    print("Query active:", recovered_query.isActive)

    print("Query status:", recovered_query.status)

    progress = recovered_query.lastProgress

    if progress is not None:

        print(
            "Latest batch ID:",
            progress.get("batchId")
        )

        print(
            "Latest input records:",
            progress.get("numInputRows")
        )

    else:

        print("Waiting for next micro-batch.")

else:

    print("Streaming query is not active.")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12 – Compare Bronze records

# COMMAND ----------

bronze_count_after = (
    spark.table(TARGET_TABLE).count()
)

print(
    "Before restart:",
    bronze_count_before
)

print(
    "After restart:",
    bronze_count_after
)

print(
    "Record count difference:",
    bronze_count_after - bronze_count_before
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13 – Validate query-specific checkpoint configuration

# COMMAND ----------

QUERY_CHECKPOINTS = {

    "fwd_premium_payment_autoloader":
        CHECKPOINT_LOCATION,

    "fwd_customer_event_autoloader":
        "<SEPARATE_CUSTOMER_QUERY_CHECKPOINT>"
}

# COMMAND ----------

# MAGIC %md
# MAGIC Validate uniqueness:

# COMMAND ----------

checkpoint_values = list(
    QUERY_CHECKPOINTS.values()
)

if len(checkpoint_values) != len(set(checkpoint_values)):
    raise ValueError(
        "Independent streaming queries cannot share a checkpoint."
    )

print("Checkpoint configuration reviewed.")