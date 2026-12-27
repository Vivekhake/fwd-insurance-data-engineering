# Databricks notebook source
# MAGIC %md
# MAGIC Cell 1 – Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T


# COMMAND ----------

# MAGIC %md
# MAGIC Cell 2 – Define project configuration

# COMMAND ----------

CATALOG = "insurance_dev"

SOURCE_TABLE = (
    f"{CATALOG}.bronze.premium_details_raw"
)

EXISTING_FACT_TABLE = (
    f"{CATALOG}.mart.fact_premium_payment"
)

EXISTING_GOLD_TABLES = [
    f"{CATALOG}.gold.premium_outstanding",
    f"{CATALOG}.gold.customer_360"
]

PLANNED_BRONZE_TABLE = (
    f"{CATALOG}.bronze.premium_payment_events_raw"
)

PLANNED_SILVER_TABLE = (
    f"{CATALOG}.silver.premium_payment_events_cleaned"
)

PLANNED_GOLD_TABLE = (
    f"{CATALOG}.gold.premium_collection_streaming_kpis"
)

print("Project configuration loaded.")

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 3 – Verify existing project tables

# COMMAND ----------

tables_to_check = [
    SOURCE_TABLE,
    EXISTING_FACT_TABLE,
    *EXISTING_GOLD_TABLES
]

def check_table(table_name):
    try:
        exists = spark.catalog.tableExists(table_name)

        return (
            "EXISTS"
            if exists
            else "NOT FOUND"
        )

    except Exception as e:
        return f"CHECK ERROR: {str(e)[:180]}"


status_rows = [
    (table_name, check_table(table_name))
    for table_name in tables_to_check
]

status_df = spark.createDataFrame(
    status_rows,
    ["table_name", "status"]
)

display(status_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 4 – Inspect the existing premium source schema

# COMMAND ----------

source_exists = spark.catalog.tableExists(
    SOURCE_TABLE
)

if source_exists:

    source_df = spark.table(SOURCE_TABLE)

    print("Existing premium source schema:")

    source_df.printSchema()

    print("Sample records:")

    display(source_df.limit(5))

else:

    print(
        "Premium source table not found. "
        "Verify the earlier Bronze ingestion step."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 5 – Validate the source event contract

# COMMAND ----------

expected_source_columns = [
    "payment_id",
    "policy_id",
    "schedule_id",
    "amount",
    "currency",
    "payment_date",
    "updated_at"
]

if source_exists:

    actual_columns = set(source_df.columns)

    missing_columns = [
        column
        for column in expected_source_columns
        if column not in actual_columns
    ]

    available_columns = [
        column
        for column in expected_source_columns
        if column in actual_columns
    ]

    print("Available expected columns:")
    print(available_columns)

    print("Missing expected columns:")
    print(missing_columns)

    if missing_columns:
        print(
            "WARNING: Source schema requires investigation."
        )
    else:
        print(
            "Source column validation passed."
        )

else:

    print(
        "Source contract validation skipped."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Define the architecture configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 6 – Architecture registry

# COMMAND ----------

architecture_rows = [

    (
        "SOURCE",
        "Payment JSONL files in Unity Catalog Volume"
    ),

    (
        "INGESTION",
        "Databricks Auto Loader using cloudFiles"
    ),

    (
        "BRONZE",
        "Store original payment event records"
    ),

    (
        "SILVER",
        "Validate and standardize payment events"
    ),

    (
        "DEDUPLICATION",
        "Use a reliable event identifier or verified duplicate rule"
    ),

    (
        "WATERMARK",
        "Use confirmed event timestamp for late event handling"
    ),

    (
        "AGGREGATION",
        "Calculate payment collection window metrics"
    ),

    (
        "PROCESSING",
        "Use foreachBatch for controlled micro-batch processing"
    ),

    (
        "TARGET",
        "Integrate with existing payment fact using Delta MERGE"
    ),

    (
        "GOLD",
        "Publish streaming payment collection KPIs"
    )
]

architecture_df = spark.createDataFrame(
    architecture_rows,
    ["component", "architecture_design"]
)

display(architecture_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Checkpoint and schema location design

# COMMAND ----------

STREAM_SOURCE_PATH = None

SCHEMA_LOCATION = None

CHECKPOINT_LOCATION = None

print("Streaming path configuration reserved for Step 56.") 