# Databricks notebook source
# MAGIC %md
# MAGIC 7. Complete PySpark implementation
# MAGIC
# MAGIC
# MAGIC Cell 1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 2 – Configure variables

# COMMAND ----------

SILVER_TABLE = (
    "insurance_dev.silver.premium_payment_events_cleaned"
)

TUMBLING_TABLE = (
    "insurance_dev.mart.premium_tumbling_kpis"
)

SLIDING_TABLE = (
    "insurance_dev.mart.premium_sliding_kpis"
)

SESSION_TABLE = (
    "insurance_dev.mart.premium_session_kpis"
)

TUMBLING_CHECKPOINT = (
    "/Volumes/insurance_dev/operations/checkpoints/"
    "fwd_insurance/streaming/window_aggregations_tumbling"
)

SLIDING_CHECKPOINT = (
    "/Volumes/insurance_dev/operations/checkpoints/"
    "fwd_insurance/streaming/window_aggregations_sliding"
)

SESSION_CHECKPOINT = (
    "/Volumes/insurance_dev/operations/checkpoints/"
    "fwd_insurance/streaming/window_aggregations_session"
)

WATERMARK_DELAY = "10 minutes"

print("Silver source:", SILVER_TABLE)
print("Watermark:", WATERMARK_DELAY)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 3 – Verify the Silver source table

# COMMAND ----------

if not spark.catalog.tableExists(SILVER_TABLE):
    raise Exception(
        f"Silver table not found: {SILVER_TABLE}"
    )

silver_df = spark.table(SILVER_TABLE)

silver_df.printSchema()

display(silver_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Check these required columns:

# COMMAND ----------

required_columns = [
    "payment_id",
    "policy_id",
    "amount",
    "currency",
    "event_timestamp"
]

missing_columns = [
    c for c in required_columns
    if c not in silver_df.columns
]

if missing_columns:
    raise Exception(
        f"Required columns missing: {missing_columns}"
    )

print("Required columns are available.")

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 4 – Read the Silver streaming table

# COMMAND ----------

payment_stream = (
    spark.readStream
    .table(SILVER_TABLE)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check:

# COMMAND ----------

print(payment_stream.isStreaming)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 5 – Convert event time

# COMMAND ----------

payment_stream = (
    payment_stream
    .withColumn(
        "event_timestamp",
        F.to_timestamp("event_timestamp")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check for invalid timestamps:

# COMMAND ----------

invalid_event_times = (
    spark.table(SILVER_TABLE)
    .filter(
        F.to_timestamp("event_timestamp").isNull()
    )
)

display(invalid_event_times.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 6 – Validate numeric payment amount

# COMMAND ----------

payment_stream = (
    payment_stream
    .withColumn(
        "amount",
        F.col("amount").cast("decimal(18,2)")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check invalid amounts:

# COMMAND ----------

invalid_amounts = (
    payment_stream
    .filter(
        F.col("amount").isNull()
        | (F.col("amount") < 0)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 7 – Apply watermark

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
# MAGIC 8. Tumbling window – Complete implementation
# MAGIC
# MAGIC Cell 8 – Create tumbling aggregation

# COMMAND ----------

tumbling_kpi = (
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

        F.sum("amount").alias(
            "total_premium_amount"
        ),

        F.avg("amount").alias(
            "average_payment_amount"
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 9 – Add business columns

# COMMAND ----------

tumbling_output = (
    tumbling_kpi
    .withColumn(
        "window_type",
        F.lit("TUMBLING")
    )
    .withColumn(
        "processed_at",
        F.current_timestamp()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 10 – Write tumbling results to Gold

# COMMAND ----------

tumbling_query = (
    tumbling_output.writeStream
    .format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        TUMBLING_CHECKPOINT
    )
    .trigger(availableNow=True)
    .toTable(TUMBLING_TABLE)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Wait for completion:

# COMMAND ----------

tumbling_query.awaitTermination()

print("Tumbling window processing completed.")

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 11 – Validate tumbling results

# COMMAND ----------

tumbling_df = spark.table(TUMBLING_TABLE)

display(
    tumbling_df
    .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "currency",
        "total_payments",
        "total_premium_amount",
        "average_payment_amount"
    )
    .orderBy("window_start")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 12 – Create sliding aggregation

# COMMAND ----------

sliding_kpi = (
    watermarked_stream
    .groupBy(
        F.window(
            F.col("event_timestamp"),
            "10 minutes",
            "5 minutes"
        ),
        F.col("currency")
    )
    .agg(
        F.count("*").alias("total_payments"),

        F.sum("amount").alias(
            "total_premium_amount"
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Understand the parameters:

# COMMAND ----------

F.window(
    "event_timestamp",
    "10 minutes",
    "5 minutes"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 13 – Add sliding window metadata

# COMMAND ----------

sliding_output = (
    sliding_kpi
    .withColumn(
        "window_type",
        F.lit("SLIDING")
    )
    .withColumn(
        "processed_at",
        F.current_timestamp()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 14 – Write sliding results

# COMMAND ----------

sliding_query = (
    sliding_output.writeStream
    .format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        SLIDING_CHECKPOINT
    )
    .trigger(availableNow=True)
    .toTable(SLIDING_TABLE)
)

# COMMAND ----------

sliding_query.awaitTermination()

print("Sliding window processing completed.")

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 15 – Validate sliding results

# COMMAND ----------

sliding_df = spark.table(SLIDING_TABLE)

display(
    sliding_df
    .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "currency",
        "total_payments",
        "total_premium_amount"
    )
    .orderBy("window_start")
)

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Session window – Complete implementation
# MAGIC Business scenario
# MAGIC
# MAGIC FWD wants to understand payment activity grouped by policy.
# MAGIC
# MAGIC Suppose policy 101 has payment events at:
# MAGIC
# MAGIC Payment	Event time
# MAGIC
# MAGIC P963	10:01
# MAGIC
# MAGIC P965	10:08
# MAGIC
# MAGIC P967	10:16
# MAGIC
# MAGIC
# MAGIC P968	10:35
# MAGIC
# MAGIC We define a session gap of 10 minutes.
# MAGIC
# MAGIC - Events at 10:01 and 10:08 belong to the same session.
# MAGIC
# MAGIC - The event at 10:16 also joins because the gap from 10:08 is only 8 minutes.
# MAGIC
# MAGIC - The event at 10:35 starts a new session because the gap from 10:16 is 19 minutes.
# MAGIC
# MAGIC A session window is based on inactivity for each grouping key.
# MAGIC
# MAGIC
# MAGIC  It is not a fixed 10-minute bucket.

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC Cell 16 – Create session aggregation

# COMMAND ----------

session_kpi = (
    watermarked_stream
    .groupBy(
        F.session_window(
            F.col("event_timestamp"),
            "10 minutes"
        ),
        F.col("policy_id"),
        F.col("currency")
    )
    .agg(
        F.count("*").alias("total_payments"),

        F.sum("amount").alias(
            "total_premium_amount"
        ),

        F.max("event_timestamp").alias(
            "last_payment_event_time"
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 17 – Add session metadata

# COMMAND ----------

session_output = (
    session_kpi
    .withColumn(
        "window_type",
        F.lit("SESSION")
    )
    .withColumn(
        "processed_at",
        F.current_timestamp()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 18 – Write session results to Gold

# COMMAND ----------

session_query = (
    session_output.writeStream
    .format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        SESSION_CHECKPOINT
    )
    .trigger(availableNow=True)
    .toTable(SESSION_TABLE)
)

# COMMAND ----------

session_query.awaitTermination()

print("Session window processing completed.")

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 19 – Validate session output

# COMMAND ----------

session_df = spark.table(SESSION_TABLE)

display(
    session_df.select(
        F.col("session_window.start").alias(
            "session_start"
        ),
        F.col("session_window.end").alias(
            "session_end"
        ),
        "policy_id",
        "currency",
        "total_payments",
        "total_premium_amount",
        "last_payment_event_time"
    )
    .orderBy("policy_id", "session_start")
)

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Business validation across Gold tables
# MAGIC
# MAGIC
# MAGIC Cell 20 – Compare tumbling totals

# COMMAND ----------

tumbling_validation = (
    spark.table(TUMBLING_TABLE)
    .groupBy("currency")
    .agg(
        F.sum("total_payments").alias(
            "total_payment_count"
        ),
        F.sum("total_premium_amount").alias(
            "total_premium_amount"
        )
    )
)

display(tumbling_validation)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 21 – Compare sliding totals

# COMMAND ----------

sliding_validation = (
    spark.table(SLIDING_TABLE)
    .groupBy("currency")
    .agg(
        F.sum("total_payments").alias(
            "window_payment_count"
        ),
        F.sum("total_premium_amount").alias(
            "window_amount"
        )
    )
)

display(sliding_validation)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 22 – Compare session totals

# COMMAND ----------

session_validation = (
    spark.table(SESSION_TABLE)
    .groupBy("currency")
    .agg(
        F.sum("total_payments").alias(
            "session_payment_count"
        ),
        F.sum("total_premium_amount").alias(
            "session_amount"
        )
    )
)

display(session_validation)

# COMMAND ----------

# MAGIC %md
# MAGIC 14. Monitoring and performance optimization

# COMMAND ----------

for query in spark.streams.active:

    print("Query ID:", query.id)

    print("Query name:", query.name)

    print("Status:", query.status)

    print("Progress:", query.lastProgress)

# COMMAND ----------

# MAGIC %md
# MAGIC Recovery code
# MAGIC
# MAGIC
# MAGIC Inspect active queries:

# COMMAND ----------

for query in spark.streams.active:
    print(query.id)
    print(query.status)
    print(query.lastProgress)