# Databricks notebook source
# MAGIC %md
# MAGIC 7. Complete practical implementation
# MAGIC
# MAGIC
# MAGIC Cell 1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 2 – Configure project variables

# COMMAND ----------

BRONZE_TABLE = (
    "insurance_dev.bronze.premium_payment_events_raw"
)

SILVER_TABLE = (
    "insurance_dev.silver.premium_payment_events_cleaned"
)

CHECKPOINT_PATH = (
    "/Volumes/insurance_dev/operations/checkpoints/fwd_insurance/streaming/checkpoints/premium_payment_events_silver_dedup"
)

print("Bronze:", BRONZE_TABLE)
print("Silver:", SILVER_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 3 – Check the source table

# COMMAND ----------

if not spark.catalog.tableExists(BRONZE_TABLE):
    raise Exception(
        f"Bronze table not found: {BRONZE_TABLE}"
    )

bronze_df = spark.table(BRONZE_TABLE)

bronze_df.printSchema()

display(bronze_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 4 – Validate mandatory fields

# COMMAND ----------

required_columns = [
    "payment_id",
    "policy_id",
    "schedule_id",
    "amount",
    "currency"
]

actual_columns = bronze_df.columns

missing_columns = [
    column
    for column in required_columns
    if column not in actual_columns
]

if missing_columns:
    raise Exception(
        f"Missing required columns: {missing_columns}"
    )

print("Required columns are available.")

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 5 – Separate invalid records

# COMMAND ----------

invalid_records = (
    bronze_df
    .filter(
        F.col("payment_id").isNull()
        | F.col("policy_id").isNull()
        | F.col("amount").isNull()
        | F.col("currency").isNull()
    )
)

valid_records = (
    bronze_df
    .filter(
        F.col("payment_id").isNotNull()
        & F.col("policy_id").isNotNull()
        & F.col("amount").isNotNull()
        & F.col("currency").isNotNull()
    )
)

print("Invalid records:", invalid_records.count())
print("Valid records:", valid_records.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 6 – Identify exact duplicate records

# COMMAND ----------

dedup_columns = [
    "payment_id",
    "policy_id",
    "schedule_id",
    "amount",
    "currency",
    "payment_date",
    "updated_at"
]

available_dedup_columns = [
    column
    for column in dedup_columns
    if column in valid_records.columns
]

print("Deduplication columns:")
print(available_dedup_columns)

# COMMAND ----------

# MAGIC %md
# MAGIC Now identify duplicate groups:

# COMMAND ----------

duplicate_groups = (
    valid_records
    .groupBy(*available_dedup_columns)
    .count()
    .filter(F.col("count") > 1)
)

display(duplicate_groups)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 7 – Remove exact duplicates

# COMMAND ----------

silver_dedup_df = (
    valid_records
    .dropDuplicates(available_dedup_columns)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check the results:

# COMMAND ----------

print(
    "Before deduplication:",
    valid_records.count()
)

print(
    "After deduplication:",
    silver_dedup_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Expected illustrative result:
# MAGIC
# MAGIC Before deduplication: 4
# MAGIC
# MAGIC After deduplication: 3

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 8 – Validate the result

# COMMAND ----------

remaining_duplicates = (
    silver_dedup_df
    .groupBy(*available_dedup_columns)
    .count()
    .filter(F.col("count") > 1)
)

print(
    "Remaining exact duplicate groups:",
    remaining_duplicates.count()
)

display(silver_dedup_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 9 – Calculate unique payment amount

# COMMAND ----------

payment_summary = (
    silver_dedup_df
    .groupBy("currency")
    .agg(
        F.count("*").alias("unique_payment_events"),
        F.sum("amount").alias("total_payment_amount")
    )
)

display(payment_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 10 – Validate the event contract

# COMMAND ----------

required_streaming_columns = [
    "event_id",
    "event_time",
    "payment_id",
    "amount"
]

missing = [
    c for c in required_streaming_columns
    if c not in bronze_df.columns
]

if missing:
    print(
        "Production streaming deduplication is blocked."
    )
    print(
        "Missing source contract fields:",
        missing
    )
else:
    print("Required event contract is available.")

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 11 – Production streaming deduplication template

# COMMAND ----------

if "event_id" not in bronze_df.columns or "event_time" not in bronze_df.columns:
    raise Exception(
        "Cannot start production deduplication: "
        "confirm event_id and event_time first."
    )

payment_stream = (
    spark.readStream
    .table(BRONZE_TABLE)
    .withColumn(
        "event_timestamp",
        F.to_timestamp("event_time")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Apply the watermark and deduplicate:

# COMMAND ----------

deduplicated_stream = (
    payment_stream
    .withWatermark(
        "event_timestamp",
        "30 minutes"
    )
    .dropDuplicatesWithinWatermark(
        ["event_id"]
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 12 – Write deduplicated events to Silver

# COMMAND ----------

if not missing:
    silver_query = (
        deduplicated_stream.writeStream
        .format("delta")
        .outputMode("append")
        .option(
            "checkpointLocation",
            CHECKPOINT_PATH
        )
        .trigger(availableNow=True)
        .toTable(SILVER_TABLE)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 13 – Validate Silver table

# COMMAND ----------

silver_df = spark.table(SILVER_TABLE)

display(
    silver_df
    .groupBy("event_id")
    .count()
    .filter(F.col("count") > 1)
)

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Handling legitimate payment updates