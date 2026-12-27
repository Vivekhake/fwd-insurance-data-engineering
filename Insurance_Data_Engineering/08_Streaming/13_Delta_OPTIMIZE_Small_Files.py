# Databricks notebook source
# MAGIC %md
# MAGIC 4. Complete practical implementation
# MAGIC
# MAGIC
# MAGIC Step 1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

print("Step 67 - Small File Optimization")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 2 – Inspect existing FWD Delta tables

# COMMAND ----------

FWD_TABLES = [
    "insurance_dev.bronze.premium_payment_event_ledger",
    "insurance_dev.mart.fact_premium_payment",
    "insurance_dev.gold.premium_outstanding"
]

for table_name in FWD_TABLES:

    if spark.catalog.tableExists(table_name):

        print("\nTable:", table_name)

        detail = spark.sql(
            f"DESCRIBE DETAIL {table_name}"
        )

        display(
            detail.select(
                "format",
                "numFiles",
                "sizeInBytes",
                "location"
            )
        )

    else:

        print("Table not available:", table_name)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 3 – Create a separate small-file demonstration table

# COMMAND ----------

DEMO_TABLE = (
    "insurance_dev.operations.delta_small_file_demo"
)

if not spark.catalog.tableExists(DEMO_TABLE):

    sample_df = (

        spark.range(0, 10000)

        .withColumnRenamed("id", "payment_id")

        .withColumn(
            "policy_id",
            (F.col("payment_id") % 500) + 1000
        )

        .withColumn(
            "amount",
            (F.col("payment_id") % 10 + 1) * 1000
        )

        .withColumn(
            "currency",
            F.lit("INR")
        )

        .withColumn(
            "payment_status",
            F.when(
                F.col("payment_id") % 3 == 0,
                "PENDING"
            ).otherwise("SUCCESS")
        )
    )

    (
        sample_df

        .repartition(20)

        .write

        .format("delta")

        .mode("overwrite")

        .saveAsTable(DEMO_TABLE)
    )

    print("Small-file demo table created")

else:

    print(
        "Demo table already exists. "
        "Existing contents preserved."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 4 – Inspect the data

# COMMAND ----------

display(
    spark.table(DEMO_TABLE)
    .limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check total records:

# COMMAND ----------

spark.table(DEMO_TABLE).agg(
    F.count("*").alias("total_records"),
    F.sum("amount").alias("total_amount")
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC Expected illustrative result:
# MAGIC
# MAGIC total_records = 10000
# MAGIC total_amount  = 55000000

# COMMAND ----------

# MAGIC %md
# MAGIC Step 5 – Measure files before optimization

# COMMAND ----------

before_detail = spark.sql(f"""
    DESCRIBE DETAIL {DEMO_TABLE}
""")

before_metrics = (

    before_detail

    .select(
        "numFiles",
        "sizeInBytes"
    )

    .first()
)

before_files = before_metrics["numFiles"]
before_size = before_metrics["sizeInBytes"]

print("Files before OPTIMIZE:", before_files)

print("Size before OPTIMIZE:", before_size, "bytes")

# COMMAND ----------

# MAGIC %md
# MAGIC For a more detailed file inspection:

# COMMAND ----------

data_files = [

    row["file_path"].rsplit("/", 1)[-1]

    for row in (
        spark.read.table(DEMO_TABLE)

        .select(F.col("_metadata.file_path").alias("file_path"))

        .distinct()

        .collect()
    )

    if row["file_path"].endswith(".parquet")
]

print("Visible Parquet files:", len(data_files))

for file_name in data_files[:10]:

    print(file_name)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6 – Understand the problem
# MAGIC
# MAGIC
# MAGIC Imagine this output:

# COMMAND ----------

# MAGIC %md
# MAGIC Files before OPTIMIZE: 20
# MAGIC
# MAGIC Size before OPTIMIZE: 150000 bytes

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7 – Execute OPTIMIZE

# COMMAND ----------

optimize_result = spark.sql(f"""
    OPTIMIZE {DEMO_TABLE}
""")

display(optimize_result)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8 – Measure files after optimization

# COMMAND ----------

after_detail = spark.sql(f"""
    DESCRIBE DETAIL {DEMO_TABLE}
""")

after_metrics = (

    after_detail

    .select(
        "numFiles",
        "sizeInBytes"
    )

    .first()
)

after_files = after_metrics["numFiles"]
after_size = after_metrics["sizeInBytes"]

print("Files before:", before_files)
print("Files after:", after_files)

print("Size before:", before_size)
print("Size after:", after_size)

# COMMAND ----------

# MAGIC %md
# MAGIC Calculate the reduction:

# COMMAND ----------

if before_files > 0:

    file_reduction = (
        (before_files - after_files)
        / before_files
    ) * 100

    print(
        "File count reduction:",
        round(file_reduction, 2),
        "%"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9 – Validate that no business data changed

# COMMAND ----------

after_df = spark.table(DEMO_TABLE)

after_count = after_df.count()

print("Before record count:", 10000)

print("After record count:", after_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate the business aggregates:

# COMMAND ----------

display(
    after_df.agg(
        F.count("*").alias("record_count"),
        F.sum("amount").alias("total_amount"),
        F.countDistinct("payment_id").alias(
            "unique_payment_ids"
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10 – Inspect OPTIMIZE transaction history

# COMMAND ----------

history_df = spark.sql(f"""
    DESCRIBE HISTORY {DEMO_TABLE}
""")

display(
    history_df.select(
        "version",
        "timestamp",
        "operation",
        "operationParameters",
        "operationMetrics"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Find the latest OPTIMIZE operation:

# COMMAND ----------

display(
    history_df.filter(
        F.col("operation") == "OPTIMIZE"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11 – Understand OPTIMIZE with WHERE

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE insurance_dev.bronze.premium_payment_event_ledger;

# COMMAND ----------

# MAGIC %md
# MAGIC For our existing event ledger, inspect its partition columns first:

# COMMAND ----------

if spark.catalog.tableExists(
    "insurance_dev.bronze.premium_payment_event_ledger"
):

    display(
        spark.sql("""
            DESCRIBE DETAIL
            insurance_dev.bronze.premium_payment_event_ledger
        """).select("partitionColumns", "numFiles")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12 – Understand OPTIMIZE and VACUUM

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Production optimization strategy for FWD Insurance

# COMMAND ----------

# MAGIC %md
# MAGIC 6. OPTIMIZE vs Z-ORDER vs Liquid Clustering

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE insurance_dev.mart.fact_premium_payment;