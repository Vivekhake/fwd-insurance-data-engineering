# Databricks notebook source
# MAGIC %md
# MAGIC 5. Complete practical implementation
# MAGIC
# MAGIC Step 1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T
from delta.tables import DeltaTable

print("Step 63 - foreachBatch and Delta MERGE")
print("Libraries imported successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 2 – Configure the existing FWD project

# COMMAND ----------

CATALOG = "insurance_dev"

SOURCE_DIR = "dbfs:/Volumes/insurance_dev/landing/incoming_files/streaming/payment"

SCHEMA_LOCATION = "/Volumes/insurance_dev/operations/checkpoints/"
"fwd_insurance/streaming/schema/step63_payment_events"

CHECKPOINT_LOCATION = (
    "/Volumes/insurance_dev/operations/checkpoints/"
    "fwd_insurance/streaming/step63_foreachbatch_merge"
)

SOURCE_TABLE = (
    "insurance_dev.bronze.premium_payment_events_raw"
)

EVENT_LEDGER_TABLE = (
    "insurance_dev.bronze.premium_payment_event_ledger"
)

QUERY_NAME = "fwd_payment_foreachbatch_merge"

# COMMAND ----------

# MAGIC %md
# MAGIC Validate the configuration:

# COMMAND ----------

paths = {
    "SOURCE_DIR": SOURCE_DIR,
    "SCHEMA_LOCATION": SCHEMA_LOCATION,
    "CHECKPOINT_LOCATION": CHECKPOINT_LOCATION
}

for name, path in paths.items():

    if path.startswith("<"):
        raise ValueError(
            f"Configure the actual {name} before proceeding."
        )

    print(name, ":", path)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 3 – Check the existing Bronze and Mart tables

# COMMAND ----------

tables_to_check = [
    "insurance_dev.bronze.premium_payment_events_raw",
    "insurance_dev.mart.fact_premium_payment",
    "insurance_dev.gold.premium_outstanding",
    "insurance_dev.gold.customer_360"
]

for table_name in tables_to_check:

    exists = spark.catalog.tableExists(table_name)

    print(table_name, ":", exists)

    if exists:
        spark.table(table_name).printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 4 – Define the payment-event schema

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

payment_schema

# COMMAND ----------

# MAGIC %md
# MAGIC Step 5 – Read the payment events using Auto Loader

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
        "rescue"
    )

    .option(
        "cloudFiles.rescuedDataColumn",
        "_corrupt_record"
    )

    .schema(payment_schema)

    .load(SOURCE_DIR)
)

print("Streaming DataFrame created")
print("Is streaming:", payment_stream.isStreaming)

payment_stream.printSchema()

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

    .withColumn(
        "_source_system",
        F.lit("FWD_PAYMENT_SYSTEM")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7 – Create a deterministic event fingerprint

# COMMAND ----------

BUSINESS_COLUMNS = [
    "payment_id",
    "policy_id",
    "schedule_id",
    "amount",
    "currency",
    "payment_date",
    "updated_at"
]

payment_events = (

    payment_stream_with_metadata

    .withColumn(
        "_event_fingerprint",

        F.sha2(
            F.to_json(
                F.struct(
                    *[
                        F.col(column).alias(column)
                        for column in BUSINESS_COLUMNS
                    ]
                )
            ),
            256
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8 – Create the event-ledger table

# COMMAND ----------

if not spark.catalog.tableExists(EVENT_LEDGER_TABLE):

    ledger_schema = T.StructType(
        payment_schema.fields
        + [
            T.StructField("_source_file", T.StringType()),
            T.StructField("_ingestion_timestamp", T.TimestampType()),
            T.StructField("_ingestion_date", T.DateType()),
            T.StructField("_source_system", T.StringType()),
            T.StructField("_event_fingerprint", T.StringType()),
        ]
    )

    empty_event_ledger = spark.createDataFrame(
        [],
        ledger_schema
    )

    (
        empty_event_ledger

        .write

        .format("delta")

        .mode("append")

        .saveAsTable(EVENT_LEDGER_TABLE)
    )

    print("Event ledger created")

else:

    print("Event ledger already exists")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate:

# COMMAND ----------

spark.table(EVENT_LEDGER_TABLE).printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9 – Write the MERGE function

# COMMAND ----------

def merge_payment_batch(batch_df, batch_id):

    print(
        f"Processing FWD payment micro-batch: {batch_id}"
    )

    if batch_df.isEmpty():

        print("Empty batch. Skipping.")
        return

    # Remove exact duplicate records within this micro-batch
    batch_deduplicated = (
        batch_df
        .dropDuplicates(["_event_fingerprint"])
    )

    # Verify target table
    if not spark.catalog.tableExists(
        EVENT_LEDGER_TABLE
    ):
        raise RuntimeError(
            "Event ledger table does not exist."
        )

    target = DeltaTable.forName(
        spark,
        EVENT_LEDGER_TABLE
    )

    # Insert records whose fingerprints do not already exist
    (
        target.alias("target")

        .merge(
            batch_deduplicated.alias("source"),

            """
            target._event_fingerprint =
            source._event_fingerprint
            """
        )

        .whenNotMatchedInsertAll()

        .execute()
    )

    print(
        f"Micro-batch {batch_id} MERGE completed."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10 – Understand the MERGE function line by line

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11 – Start the foreachBatch streaming query

# COMMAND ----------

existing_query = next(
    (
        q for q in spark.streams.active
        if q.name == QUERY_NAME
    ),
    None
)

if existing_query is not None:

    raise RuntimeError(
        "This Step 63 query is already running."
    )

else:

    print("No active Step 63 query found.")

# COMMAND ----------

# MAGIC %md
# MAGIC Start the query:

# COMMAND ----------

payment_merge_query = (

    payment_events

    .writeStream

    .foreachBatch(merge_payment_batch)

    .option(
        "checkpointLocation",
        CHECKPOINT_LOCATION
    )

    .queryName(QUERY_NAME)

    .trigger(
        availableNow=True
    )

    .start()
)

print("Step 63 streaming query started")
print("Query name:", payment_merge_query.name)
print("Active:", payment_merge_query.isActive)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12 – Monitor streaming progress

# COMMAND ----------

print("Query status:")
print(payment_merge_query.status)

print("Query active:")
print(payment_merge_query.isActive)

progress = payment_merge_query.lastProgress

if progress is not None:

    print(
        "Batch ID:",
        progress.get("batchId")
    )

    print(
        "Input records:",
        progress.get("numInputRows")
    )

else:

    print("Waiting for the first micro-batch.")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13 – Validate the event ledger

# COMMAND ----------

event_ledger_df = spark.table(EVENT_LEDGER_TABLE)

print("Total events in event ledger:")

event_ledger_df.select(
    F.count("*").alias("total_events")
).show()

display(
    event_ledger_df.orderBy(
        F.col("_ingestion_timestamp").desc()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check for duplicate fingerprints:

# COMMAND ----------

duplicate_fingerprints = (

    event_ledger_df

    .groupBy("_event_fingerprint")

    .count()

    .filter(F.col("count") > 1)
)

print("Duplicate fingerprint count:")

duplicate_fingerprints.count()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 14 – Validate payment history

# COMMAND ----------

payment_history = (

    event_ledger_df

    .groupBy("payment_id")

    .agg(

        F.count("*").alias("event_versions"),

        F.min("amount").alias("minimum_amount"),

        F.max("amount").alias("maximum_amount")

    )

    .filter(
        F.col("event_versions") > 1
    )
)

display(payment_history)

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Integrate with the existing Mart fact table

# COMMAND ----------

MART_TABLE = "insurance_dev.mart.fact_premium_payment"

if spark.catalog.tableExists(MART_TABLE):

    mart_df = spark.table(MART_TABLE)

    print("Existing Mart schema:")
    mart_df.printSchema()

    display(mart_df.limit(10))

else:

    print("Mart fact table not found.")

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Recovery and failure handling

# COMMAND ----------

if not payment_merge_query.isActive:

    print("Streaming query stopped.")

    print(
        "Exception:",
        payment_merge_query.exception()
    )

else:

    print("Streaming query is active.")

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario C – Stop the query gracefully

# COMMAND ----------

payment_merge_query.stop()

print("Step 63 query stopped")
print("Active:", payment_merge_query.isActive)