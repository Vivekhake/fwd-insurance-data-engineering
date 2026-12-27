# Databricks notebook source
# MAGIC %md
# MAGIC 8. Complete practical implementation – cell by cell
# MAGIC
# MAGIC
# MAGIC Cell 1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *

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

TEST_TARGET_TABLE = (
    "insurance_dev.silver.watermark_test_kpis"
)

CHECKPOINT_PATH = (
    "/Volumes/insurance_dev/operations/checkpoints/"
    "fwd_insurance/streaming/step61_watermark_test"
)

WATERMARK_DELAY = "10 minutes"

WINDOW_DURATION = "10 minutes"

print("Bronze table:", BRONZE_TABLE)
print("Silver table:", SILVER_TABLE)
print("Test target:", TEST_TARGET_TABLE)
print("Watermark delay:", WATERMARK_DELAY)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 3 – Check the existing Bronze schema

# COMMAND ----------

if not spark.catalog.tableExists(BRONZE_TABLE):
    raise Exception(
        f"Bronze table does not exist: {BRONZE_TABLE}"
    )

bronze_df = spark.table(BRONZE_TABLE)

bronze_df.printSchema()

display(bronze_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 4 – Validate the event-time contract

# COMMAND ----------

required_columns = [
    "payment_id",
    "amount",
    "currency",
    "event_timestamp"
]

missing_columns = [
    column
    for column in required_columns
    if column not in bronze_df.columns
]

if missing_columns:
    print("Event-time processing is not ready.")
    print("Missing columns:", missing_columns)
else:
    print("Required event-time columns are available.")

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 5 – Inspect event-time values

# COMMAND ----------

event_time_df = (
    bronze_df
    .withColumn(
        "event_timestamp",
        F.to_timestamp("event_time")
    )
)

display(
    event_time_df.select(
        "payment_id",
        "amount",
        "event_timestamp"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check invalid timestamp records:

# COMMAND ----------

invalid_timestamp_df = (
    event_time_df
    .filter(
        F.col("event_timestamp").isNull()
    )
)

display(invalid_timestamp_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 6 – Read the Silver streaming source

# COMMAND ----------

payment_stream = (
    spark.readStream
    .table(BRONZE_TABLE)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check:

# COMMAND ----------

print(payment_stream.isStreaming)

# COMMAND ----------

# MAGIC %md
# MAGIC Expected:
# MAGIC True

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 7 – Parse the event timestamp

# COMMAND ----------

payment_stream = (
    payment_stream
    .withColumn(
        "event_timestamp",
        F.to_timestamp("event_time")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 8 – Apply the watermark

# COMMAND ----------

watermarked_stream = (
    payment_stream
    .withWatermark(
        "event_timestamp",
        WATERMARK_DELAY
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 9 – Create 10-minute payment windows

# COMMAND ----------

payment_window_kpi = (
    watermarked_stream
    .groupBy(
        F.window(
            F.col("event_timestamp"),
            "10 minutes"
        ),
        F.col("currency")
    )
    .agg(
        F.count("*").alias("total_payments"),
        F.sum("amount").alias("total_amount")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 10 – Write completed windows to the test Gold table

# COMMAND ----------

watermark_query = (
    payment_window_kpi.writeStream
    .format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        CHECKPOINT_PATH
    )
    .trigger(availableNow=True)
    .toTable(TEST_TARGET_TABLE)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Wait for completion:

# COMMAND ----------

watermark_query.awaitTermination()

print("Watermark test query completed.")

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 11 – Validate the Gold output

# COMMAND ----------

gold_test_df = spark.table(TEST_TARGET_TABLE)

display(
    gold_test_df.orderBy(
        "window.start",
        "currency"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 9. How to test late-arriving events properly
# MAGIC
# MAGIC We need to understand an important detail: Spark's watermark progresses based on observed event-time data, not simply on the system clock.
# MAGIC
# MAGIC Consider this test:
# MAGIC
# MAGIC Event	Event timestamp	Arrival order
# MAGIC
# MAGIC P101	10:00	1
# MAGIC
# MAGIC P102	10:05	2
# MAGIC
# MAGIC P103	10:30	3
# MAGIC
# MAGIC P104	10:08	4
# MAGIC
# MAGIC Assume a 10-minute watermark.
# MAGIC
# MAGIC After Spark observes 10:30, the approximate watermark advances to 10:20. The event at 10:08 is now older than the watermark.
# MAGIC
# MAGIC For a stateful window aggregation, that late event may be dropped because its window is already beyond the allowed lateness boundary.
# MAGIC
# MAGIC This is why event-time ordering matters.

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 12 – Inspect window boundaries

# COMMAND ----------

display(
    gold_test_df.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "currency",
        "total_payments",
        "total_amount"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 13 – Validate aggregate totals

# COMMAND ----------

display(
    gold_test_df.groupBy("currency")
    .agg(
        F.sum("total_payments").alias(
            "payments_in_emitted_windows"
        ),
        F.sum("total_amount").alias(
            "amount_in_emitted_windows"
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 14 – Inspect streaming progress
# MAGIC
# MAGIC
# MAGIC For a running query:

# COMMAND ----------

if watermark_query.isActive:
    print(watermark_query.status)

    print(watermark_query.lastProgress)
else:
    print("Query is no longer active.")

# COMMAND ----------

# MAGIC %md
# MAGIC Example – 30-minute watermark

# COMMAND ----------

watermarked_stream_30 = (
    payment_stream
    .withWatermark(
        "event_timestamp",
        "30 minutes"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Example – 1-hour watermark

# COMMAND ----------

watermarked_stream_60 = (
    payment_stream
    .withWatermark(
        "event_timestamp",
        "1 hour"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Event-time watermarking with streaming deduplication
# MAGIC
# MAGIC This connects Step 61 with Step 60.
# MAGIC
# MAGIC Suppose the source provides:
# MAGIC
# MAGIC event_id
# MAGIC
# MAGIC payment_id
# MAGIC
# MAGIC event_timestamp
# MAGIC
# MAGIC amount
# MAGIC
# MAGIC
# MAGIC We can use:

# COMMAND ----------

deduplicated_payment_stream = (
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
# MAGIC 13. Important difference: Watermark vs checkpoint

# COMMAND ----------

# payment_stream = (
#     spark.readStream
#     .table(BRONZE_TABLE)
#     .withWatermark(
#         "event_timestamp",
#         "10 minutes"
#     )
# )

# COMMAND ----------

# .option(
#     "checkpointLocation",
#     CHECKPOINT_PATH
# )

# COMMAND ----------

# MAGIC %md
# MAGIC Recovery example – query status

# COMMAND ----------

for query in spark.streams.active:
    print("Query name:", query.name)
    print("Query ID:", query.id)
    print("Is active:", query.isActive)
    print("Status:", query.status)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect the latest progress:

# COMMAND ----------

for query in spark.streams.active:
    print(query.lastProgress)