# Databricks notebook source
# MAGIC %md
# MAGIC 4. Complete practical implementation
# MAGIC
# MAGIC
# MAGIC Step 1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T
from delta.tables import DeltaTable
from datetime import datetime, timezone
import traceback
import uuid

print("Step 64 - Streaming Failure Recovery")
print("Libraries imported successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 2 – Configure the existing project

# COMMAND ----------

CATALOG = "insurance_dev"

SOURCE_DIR = "dbfs:/Volumes/insurance_dev/landing/incoming_files/streaming/payment"

SCHEMA_LOCATION = (
    "/Volumes/insurance_dev/operations/checkpoints/"
    "fwd_insurance/streaming/schema/step63_payment_events"
)

CHECKPOINT_LOCATION = (
    "/Volumes/insurance_dev/operations/checkpoints/"
    "fwd_insurance/streaming/step63_foreachbatch_merge"
)

EVENT_LEDGER_TABLE = (
    "insurance_dev.bronze.premium_payment_event_ledger"
)

BRONZE_TABLE = (
    "insurance_dev.bronze.premium_payment_events_raw"
)

AUDIT_TABLE = (
    "insurance_dev.operations.streaming_recovery_audit"
)

QUERY_NAME = "fwd_payment_foreachbatch_merge"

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

    if path.startswith("<"):
        raise ValueError(
            f"Configure the real {name} from previous steps."
        )

    print(name, ":", path)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 3 – Check existing tables

# COMMAND ----------

required_tables = [
    BRONZE_TABLE,
    EVENT_LEDGER_TABLE,
    "insurance_dev.mart.fact_premium_payment",
    "insurance_dev.gold.premium_outstanding"
]

for table_name in required_tables:

    exists = spark.catalog.tableExists(table_name)

    print(table_name, ":", exists)

    if exists:
        spark.table(table_name).printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 4 – Inspect active streaming queries

# COMMAND ----------

active_queries = spark.streams.active

print("Active streaming queries:", len(active_queries))

for q in active_queries:

    print("--------------------------------")

    print("Name:", q.name)
    print("Query ID:", q.id)
    print("Run ID:", q.runId)
    print("Active:", q.isActive)
    print("Status:", q.status)

# COMMAND ----------

# MAGIC %md
# MAGIC Find the Step 63 query:

# COMMAND ----------

payment_query = next(
    (
        q for q in spark.streams.active
        if q.name == QUERY_NAME
    ),
    None
)

if payment_query:

    print("Payment query found")
    print(payment_query.status)

else:

    print("Payment query is not active")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 5 – Capture streaming progress

# COMMAND ----------

if payment_query:

    progress = payment_query.lastProgress

    if progress:

        print("Batch ID:", progress.get("batchId"))

        print(
            "Input records:",
            progress.get("numInputRows")
        )

        print(
            "Processing durations:",
            progress.get("durationMs")
        )

        print(
            "Source progress:",
            progress.get("sources")
        )

    else:

        print("No completed micro-batch available yet.")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6 – Create the recovery audit table

# COMMAND ----------

audit_schema = T.StructType([

    T.StructField(
        "recovery_id",
        T.StringType(),
        False
    ),

    T.StructField(
        "query_name",
        T.StringType(),
        True
    ),

    T.StructField(
        "batch_id",
        T.LongType(),
        True
    ),

    T.StructField(
        "failure_reason",
        T.StringType(),
        True
    ),

    T.StructField(
        "recovery_status",
        T.StringType(),
        True
    ),

    T.StructField(
        "event_timestamp",
        T.TimestampType(),
        True
    )
])

# COMMAND ----------

# MAGIC %md
# MAGIC Create the table only if it does not already exist:

# COMMAND ----------

if not spark.catalog.tableExists(AUDIT_TABLE):

    empty_audit_df = spark.createDataFrame(
        [],
        audit_schema
    )

    (
        empty_audit_df
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(AUDIT_TABLE)
    )

    print("Recovery audit table created")

else:

    print("Recovery audit table already exists")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7 – Create an audit logging function

# COMMAND ----------

def log_recovery_event(
    query_name,
    batch_id,
    failure_reason,
    recovery_status
):

    record = [(
        str(uuid.uuid4()),
        query_name,
        batch_id,
        str(failure_reason)[:4000],
        recovery_status,
        datetime.now(timezone.utc).replace(tzinfo=None)
    )]

    audit_df = spark.createDataFrame(
        record,
        audit_schema
    )

    (
        audit_df
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(AUDIT_TABLE)
    )

    print(
        "Recovery audit written:",
        recovery_status
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Test the audit function with a harmless event:

# COMMAND ----------

log_recovery_event(
    QUERY_NAME,
    None,
    "Recovery audit initialization",
    "TEST"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate:

# COMMAND ----------

display(
    spark.table(AUDIT_TABLE)
    .orderBy(F.col("event_timestamp").desc())
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8 – Create a controlled failure simulation

# COMMAND ----------

def controlled_failure_test(batch_df, batch_id):

    print("Test batch:", batch_id)

    raise RuntimeError(
        "SIMULATED_FAILURE_FOR_STEP64_TRAINING"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9 – Understand the recovery process
# MAGIC
# MAGIC The actual recovery process follows this order:
# MAGIC
# MAGIC 1. Inspect the exception.
# MAGIC
# MAGIC 2. Identify the failed batch and source.
# MAGIC
# MAGIC 3. Confirm whether the target transaction committed.
# MAGIC
# MAGIC 4. Fix the underlying issue.
# MAGIC
# MAGIC 5. Restart the same logical query using the original checkpoint.
# MAGIC
# MAGIC 6. Validate the output.
# MAGIC
# MAGIC For example:

# COMMAND ----------

def inspect_query_exception(query):

    if query is None:

        print("No retained query handle available.")

        return

    print("Query:", query.name)

    print("Active:", query.isActive)

    print("Status:", query.status)

    exception = query.exception()

    if exception is not None:

        print("Streaming exception:")
        print(exception)

    else:

        print("No query exception reported.")

# COMMAND ----------

# MAGIC %md
# MAGIC Call it using a retained Step 63 query handle, if available:

# COMMAND ----------

inspect_query_exception(payment_query)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10 – Rebuild the same logical streaming query

# COMMAND ----------

existing_query = next(
    (
        q for q in spark.streams.active
        if q.name == QUERY_NAME
    ),
    None
)

if existing_query:

    raise RuntimeError(
        "The payment query is already active. "
        "Do not start a duplicate query."
    )

print("Ready to restart the logical query.")

# COMMAND ----------

# MAGIC %md
# MAGIC Restart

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

def merge_payment_batch(batch_df, batch_id):

    print(
        f"Processing FWD payment micro-batch: {batch_id}"
    )

    if batch_df.isEmpty():

        print("Empty batch. Skipping.")
        return

    batch_deduplicated = (
        batch_df
        .dropDuplicates(["_event_fingerprint"])
    )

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

recovered_query = (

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

print("Recovery query started")
print("Query name:", recovered_query.name)
print("Active:", recovered_query.isActive)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11 – Validate recovery output
# MAGIC
# MAGIC
# MAGIC Check the event ledger:

# COMMAND ----------

recovered_events = spark.table(EVENT_LEDGER_TABLE)

print("Total event-ledger records:")

recovered_events.select(
    F.count("*").alias("total_records")
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC Check duplicate fingerprints:

# COMMAND ----------

duplicate_check = (

    recovered_events

    .groupBy("_event_fingerprint")

    .count()

    .filter(F.col("count") > 1)
)

duplicate_count = duplicate_check.count()

print(
    "Duplicate fingerprint groups:",
    duplicate_count
)

# COMMAND ----------

# MAGIC %md
# MAGIC Expected:
# MAGIC
# MAGIC
# MAGIC Duplicate fingerprint groups: 0

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12 – Validate recovery audit history

# COMMAND ----------

display(
    spark.table(AUDIT_TABLE)
    .orderBy(
        F.col("event_timestamp").desc()
    )
)

# COMMAND ----------

log_recovery_event(
    QUERY_NAME,
    None,
    "Recovered after correcting the underlying issue",
    "RECOVERED"
)