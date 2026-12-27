# Databricks notebook source
# MAGIC %md
# MAGIC 4. Complete practical implementation
# MAGIC
# MAGIC
# MAGIC Step 1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable
from datetime import datetime

print("Step 65: Delta Transaction Log and ACID")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 2 – Configure the existing project table

# COMMAND ----------

EVENT_LEDGER_TABLE = (
    "insurance_dev.bronze.premium_payment_event_ledger"
)

table_exists = spark.catalog.tableExists(
    EVENT_LEDGER_TABLE
)

print("Table exists:", table_exists)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 3 – Inspect the Delta table

# COMMAND ----------

if table_exists:

    detail_df = spark.sql(f"""
        DESCRIBE DETAIL {EVENT_LEDGER_TABLE}
    """)

    display(detail_df)

else:

    print("Event ledger is not available yet.")

# COMMAND ----------

EVENT_LEDGER_TABLE = "insurance_dev.bronze.premium_payment_event_ledger"

detail = spark.sql(f"""
    DESCRIBE DETAIL {EVENT_LEDGER_TABLE}
""")

display(detail)

# COMMAND ----------

location = detail.first()["location"]

print("Location:", repr(location))
print("Location available:", bool(location))

# COMMAND ----------

for column in history_df.columns:
    print(column)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 4 – Read transaction history
# MAGIC
# MAGIC
# MAGIC Delta Lake provides DESCRIBE HISTORY.

# COMMAND ----------

if table_exists:

    history_df = spark.sql(f"""
        DESCRIBE HISTORY {EVENT_LEDGER_TABLE}
    """)

    display(history_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 5 – Find the latest transaction version

# COMMAND ----------

if table_exists:

    latest_version = (

        spark.sql(f"""
            DESCRIBE HISTORY {EVENT_LEDGER_TABLE}
        """)

        .select(
            F.max("version").alias("latest_version")
        )

        .first()["latest_version"]
    )

    print("Latest Delta version:", latest_version)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6 – Read a specific historical version

# COMMAND ----------

if table_exists and latest_version is not None:

    historical_df = (

        spark.read

        .format("delta")

        .option(
            "versionAsOf",
            latest_version
        )

        .table(EVENT_LEDGER_TABLE)
    )

    display(historical_df)

# COMMAND ----------

# MAGIC %md
# MAGIC For example, if the latest version is 4:

# COMMAND ----------

historical_df = (

    spark.read

    .format("delta")

    .option("versionAsOf", 2)

    .table(EVENT_LEDGER_TABLE)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7 – Understand transaction-log JSON

# COMMAND ----------

if table_exists:

    location = (

        spark.sql(f"""
            DESCRIBE DETAIL {EVENT_LEDGER_TABLE}
        """)

        .select("location")

        .first()["location"]
    )

    if location:

        delta_log_path = location.rstrip("/") + "/_delta_log"

        print("Delta log location:", delta_log_path)

        display(
            dbutils.fs.ls(delta_log_path)
        )

    # else:

    #     print(
    #         "No accessible storage location for this Unity Catalog "
    #         "managed table - the raw _delta_log JSON files live in "
    #         "internal, hidden storage and cannot be listed here."
    #     )

# COMMAND ----------

if table_exists:

    commits_df = spark.sql(f"""
        DESCRIBE HISTORY {EVENT_LEDGER_TABLE}
    """)

    display(
        commits_df

        .select(
            "version",
            "timestamp",
            "operation",
            "operationParameters",
            "operationMetrics"
        )

        .orderBy(F.desc("version"))
    )

    import json

    latest_commit = (
        commits_df
        .orderBy(F.desc("version"))
        .first()
    )

    print("Latest commit (what one _delta_log JSON entry looks like):")

    print(
        json.dumps(
            latest_commit.asDict(recursive=True),
            indent=2,
            default=str
        )
    )

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     table_catalog,
# MAGIC     table_schema,
# MAGIC     table_name,
# MAGIC     table_type
# MAGIC FROM insurance_dev.information_schema.tables
# MAGIC WHERE LOWER(table_name) LIKE '%event%ledger%';

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9 – Perform a safe ACID demonstration

# COMMAND ----------

# MAGIC %sql
# MAGIC use schema bronze;

# COMMAND ----------

DEMO_TABLE = (
    "insurance_dev.operations.delta_acid_demo"
)

demo_data = [
    (1001, 10000, "INR", "SUCCESS"),
    (1002, 15000, "INR", "SUCCESS"),
    (1003, 20000, "INR", "PENDING")
]

demo_schema = [
    "payment_id",
    "amount",
    "currency",
    "payment_status"
]

demo_df = spark.createDataFrame(
    demo_data,
    demo_schema
)

# COMMAND ----------

# MAGIC %md
# MAGIC Create the table only if it does not already exist:

# COMMAND ----------

if not spark.catalog.tableExists(DEMO_TABLE):

    (
        demo_df.write

        .format("delta")

        .saveAsTable(DEMO_TABLE)
    )

    print("Demo table created")

else:

    print(
        "Demo table already exists. "
        "Preserving its current contents."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect:

# COMMAND ----------

display(
    spark.table(DEMO_TABLE)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10 – Execute an UPDATE transaction

# COMMAND ----------

if spark.catalog.tableExists(DEMO_TABLE):

    spark.sql(f"""
        UPDATE {DEMO_TABLE}

        SET payment_status = 'SUCCESS'

        WHERE payment_id = 1003
    """)

    print("UPDATE transaction completed")

# COMMAND ----------

# MAGIC %md
# MAGIC Check:

# COMMAND ----------

display(
    spark.table(DEMO_TABLE)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11 – Execute a MERGE transaction

# COMMAND ----------

updates = [
    (1002, 18000, "INR", "SUCCESS"),
    (1004, 12000, "INR", "SUCCESS")
]

updates_df = spark.createDataFrame(
    updates,
    demo_schema
)

# COMMAND ----------

# MAGIC %md
# MAGIC Perform MERGE:

# COMMAND ----------

delta_demo = DeltaTable.forName(
    spark,
    DEMO_TABLE
)

(
    delta_demo.alias("target")

    .merge(
        updates_df.alias("source"),

        "target.payment_id = source.payment_id"
    )

    .whenMatchedUpdate(set={

        "amount": "source.amount",

        "currency": "source.currency",

        "payment_status": "source.payment_status"

    })

    .whenNotMatchedInsert(values={

        "payment_id": "source.payment_id",

        "amount": "source.amount",

        "currency": "source.currency",

        "payment_status": "source.payment_status"

    })

    .execute()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check:

# COMMAND ----------

display(
    spark.table(DEMO_TABLE)
    .orderBy("payment_id")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12 – Verify transaction history after changes

# COMMAND ----------

display(
    spark.sql(f"""
        DESCRIBE HISTORY {DEMO_TABLE}
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13 – Demonstrate Time Travel

# COMMAND ----------

demo_history = spark.sql(f"""
    DESCRIBE HISTORY {DEMO_TABLE}
""")

display(demo_history)

# COMMAND ----------

# MAGIC %md
# MAGIC Get the version immediately before the latest transaction:

# COMMAND ----------

versions = (

    demo_history

    .select("version")

    .orderBy(F.col("version").desc())

    .collect()
)

print([
    row["version"] for row in versions
])

# COMMAND ----------

# MAGIC %md
# MAGIC Choose a version from the displayed list:

# COMMAND ----------

# Replace with an actual version from your history.
HISTORICAL_VERSION = 0

historical_demo = (

    spark.read

    .format("delta")

    .option(
        "versionAsOf",
        HISTORICAL_VERSION
    )

    .table(DEMO_TABLE)
)

display(historical_demo)