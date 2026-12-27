# Databricks notebook source
# MAGIC %md
# MAGIC 1. Real-world business scenario

# COMMAND ----------

# MAGIC %sql
# MAGIC DELETE FROM insurance_dev.mart.fact_premium_payment
# MAGIC WHERE payment_status = 'SUCCESS';

# COMMAND ----------

# MAGIC %md
# MAGIC 3. Practical implementation
# MAGIC
# MAGIC
# MAGIC Step 1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

print("Step 66 - Time Travel and RESTORE")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 2 – Configure the existing project table

# COMMAND ----------

DEMO_TABLE = (
    "insurance_dev.operations.delta_acid_demo"
)

exists = spark.catalog.tableExists(DEMO_TABLE)

print("Demo table exists:", exists)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 3 – Inspect current table data

# COMMAND ----------

display(
    spark.table(DEMO_TABLE)
    .orderBy("payment_id")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check the record count:

# COMMAND ----------

current_count = (
    spark.table(DEMO_TABLE).count()
)

print("Current records:", current_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 4 – Check Delta transaction history

# COMMAND ----------

history_df = spark.sql(f"""
    DESCRIBE HISTORY {DEMO_TABLE}
""")

display(history_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Find the available versions:

# COMMAND ----------

history_df.select(
    "version",
    "timestamp",
    "operation",
    "operationParameters"
).orderBy(
    F.col("version").desc()
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 5 – Read an older version using Time Travel

# COMMAND ----------

OLD_VERSION = 0

historical_df = (

    spark.read

    .format("delta")

    .option(
        "versionAsOf",
        OLD_VERSION
    )

    .table(DEMO_TABLE)
)

display(historical_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Compare the historical and current counts:

# COMMAND ----------

old_count = historical_df.count()

current_count = spark.table(DEMO_TABLE).count()

print("Historical count:", old_count)
print("Current count:", current_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6 – Compare historical and current records

# COMMAND ----------

historical_df.createOrReplaceTempView(
    "historical_payment_data"
)

spark.table(DEMO_TABLE).createOrReplaceTempView(
    "current_payment_data"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Find records that existed historically but not currently:

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM historical_payment_data
# MAGIC
# MAGIC EXCEPT
# MAGIC
# MAGIC SELECT *
# MAGIC FROM current_payment_data;

# COMMAND ----------

# MAGIC %md
# MAGIC Find records that exist currently but did not exist historically:

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM current_payment_data
# MAGIC
# MAGIC EXCEPT
# MAGIC
# MAGIC SELECT *
# MAGIC FROM historical_payment_data;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7 – Create a controlled DELETE demonstration

# COMMAND ----------

target_record = (

    spark.table(DEMO_TABLE)

    .filter(
        F.col("payment_id") == 1004
    )

    .count()
)

print("Records matching payment 1004:", target_record)

# COMMAND ----------

# MAGIC %md
# MAGIC Proceed only if the result is exactly 1.

# COMMAND ----------

if target_record == 1:

    spark.sql(f"""
        DELETE FROM {DEMO_TABLE}

        WHERE payment_id = 1004
    """)

    print("Demo DELETE completed")

else:

    print(
        "Expected exactly one matching record. "
        "No DELETE performed."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Verify:

# COMMAND ----------

display(
    spark.table(DEMO_TABLE)
    .orderBy("payment_id")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Record the new version:

# COMMAND ----------

display(
    spark.sql(f"""
        DESCRIBE HISTORY {DEMO_TABLE}
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8 – Restore the previous version

# COMMAND ----------

# Replace with the actual pre-DELETE version.
RESTORE_VERSION = 2

# COMMAND ----------

# MAGIC %md
# MAGIC Before restoring, validate the chosen version:

# COMMAND ----------

available_versions = [

    row["version"]

    for row in (

        spark.sql(f"""
            DESCRIBE HISTORY {DEMO_TABLE}
        """)

        .select("version")

        .collect()
    )
]

if RESTORE_VERSION not in available_versions:

    raise ValueError(
        "Selected version is not available."
    )

print("Selected restore version:", RESTORE_VERSION)

# COMMAND ----------

# MAGIC %md
# MAGIC Now restore:

# COMMAND ----------

spark.sql(f"""
    RESTORE TABLE {DEMO_TABLE}

    TO VERSION AS OF {RESTORE_VERSION}
""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9 – Verify restored records

# COMMAND ----------

display(
    spark.table(DEMO_TABLE)
    .orderBy("payment_id")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check payment 1004:

# COMMAND ----------

display(
    spark.table(DEMO_TABLE)
    .filter(
        F.col("payment_id") == 1004
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10 – Verify RESTORE history

# COMMAND ----------

restore_history = spark.sql(f"""
    DESCRIBE HISTORY {DEMO_TABLE}
""")

display(
    restore_history.select(
        "version",
        "timestamp",
        "operation",
        "operationParameters",
        "operationMetrics"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 4. Time Travel using timestamp

# COMMAND ----------

travel_timestamp = (

    spark.sql(f"""
        DESCRIBE HISTORY {DEMO_TABLE}
    """)

    .filter("operation = 'MERGE'")

    .select("timestamp")

    .orderBy("version", ascending=False)

    .first()["timestamp"]

    .strftime("%Y-%m-%d %H:%M:%S")
)

print("Time-travel timestamp (MERGE commit):", travel_timestamp)

timestamp_df = (

    spark.read

    .format("delta")

    .option(
        "timestampAsOf",
        travel_timestamp
    )

    .table(DEMO_TABLE)
)

display(timestamp_df)