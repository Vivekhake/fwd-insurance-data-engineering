# Databricks notebook source
# MAGIC %md
# MAGIC 4. Complete practical implementation
# MAGIC
# MAGIC
# MAGIC Step 1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable
import time

print("Step 68 - Z-ORDER and Data Skipping")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 2 – Configure our practice table
# MAGIC
# MAGIC
# MAGIC We will use the separate table created in Step 67:

# COMMAND ----------

DEMO_TABLE = (
    "insurance_dev.operations.delta_small_file_demo"
)

if not spark.catalog.tableExists(DEMO_TABLE):

    raise ValueError(
        "Demo table is missing. "
        "Complete Step 67 first."
    )

print("Demo table found:", DEMO_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 3 – Inspect table details

# COMMAND ----------

detail_df = spark.sql(f"""
    DESCRIBE DETAIL {DEMO_TABLE}
""")

display(
    detail_df.select(
        "format",
        "numFiles",
        "sizeInBytes",
        "partitionColumns",
        "properties"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check the schema:

# COMMAND ----------

spark.table(DEMO_TABLE).printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 4 – Identify frequently filtered columns

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.operations.delta_small_file_demo
# MAGIC WHERE policy_id = 1050;

# COMMAND ----------

# MAGIC %md
# MAGIC Let's inspect how many records match:

# COMMAND ----------

policy_count = (

    spark.table(DEMO_TABLE)

    .filter(
        F.col("policy_id") == 1050
    )

    .count()
)

print("Records for policy 1050:", policy_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 5 – Understand the data distribution

# COMMAND ----------

display(
    spark.table(DEMO_TABLE)

    .groupBy("policy_id")

    .count()

    .orderBy("policy_id")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect the policy ID range:

# COMMAND ----------

display(
    spark.table(DEMO_TABLE).agg(
        F.min("policy_id").alias("minimum_policy_id"),
        F.max("policy_id").alias("maximum_policy_id"),
        F.countDistinct("policy_id").alias(
            "distinct_policy_ids"
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6 – Run a baseline query
# MAGIC
# MAGIC
# MAGIC Before Z-ORDER, execute the query:

# COMMAND ----------

baseline_query = (

    spark.table(DEMO_TABLE)

    .filter(
        F.col("policy_id") == 1050
    )

    .select(
        "payment_id",
        "policy_id",
        "amount",
        "payment_status"
    )
)

baseline_query.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute it:

# COMMAND ----------

start_time = time.perf_counter()

baseline_count = baseline_query.count()

baseline_duration = (
    time.perf_counter() - start_time
)

print("Baseline records:", baseline_count)

print(
    "Baseline duration:",
    round(baseline_duration, 4),
    "seconds"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7 – Inspect Delta data-skipping statistics

# COMMAND ----------

display(
    spark.sql(f"""
        DESCRIBE DETAIL {DEMO_TABLE}
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect the table's transaction history:

# COMMAND ----------

display(
    spark.sql(f"""
        DESCRIBE HISTORY {DEMO_TABLE}
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8 – Execute Z-ORDER

# COMMAND ----------

zorder_result = spark.sql(f"""
    OPTIMIZE {DEMO_TABLE}
    ZORDER BY (policy_id)
""")

display(zorder_result)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9 – Verify the Z-ORDER operation

# COMMAND ----------

history_df = spark.sql(f"""
    DESCRIBE HISTORY {DEMO_TABLE}
""")

display(
    history_df.filter(
        F.col("operation") == "OPTIMIZE"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect operation metrics:

# COMMAND ----------

display(
    history_df.select(
        "version",
        "operation",
        "operationParameters",
        "operationMetrics"
    ).orderBy(
        F.col("version").desc()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10 – Run the same query after Z-ORDER

# COMMAND ----------

optimized_query = (

    spark.table(DEMO_TABLE)

    .filter(
        F.col("policy_id") == 1050
    )

    .select(
        "payment_id",
        "policy_id",
        "amount",
        "payment_status"
    )
)

optimized_query.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute:

# COMMAND ----------

start_time = time.perf_counter()

optimized_count = optimized_query.count()

optimized_duration = (
    time.perf_counter() - start_time
)

print("Optimized records:", optimized_count)

print(
    "Optimized duration:",
    round(optimized_duration, 4),
    "seconds"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Compare:

# COMMAND ----------

print("Baseline duration:", baseline_duration)

print("Optimized duration:", optimized_duration)

print("Baseline records:", baseline_count)

print("Optimized records:", optimized_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11 – Validate data consistency
# MAGIC

# COMMAND ----------

before_count = spark.table(DEMO_TABLE).count()

print("Current record count:", before_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Check unique payment IDs:

# COMMAND ----------

display(
    spark.table(DEMO_TABLE).agg(
        F.count("*").alias("total_records"),
        F.countDistinct("payment_id").alias(
            "unique_payment_ids"
        ),
        F.sum("amount").alias("total_amount")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Z-ORDER using multiple columns

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE insurance_dev.operations.delta_small_file_demo
# MAGIC ZORDER BY (policy_id, payment_status);

# COMMAND ----------

# MAGIC %md
# MAGIC 7. FWD Insurance production example

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL insurance_dev.mart.fact_premium_payment;

# COMMAND ----------

# MAGIC %md
# MAGIC Check the schema:

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE insurance_dev.mart.fact_premium_payment;

# COMMAND ----------

# MAGIC %md
# MAGIC Only if the table is an appropriate non-liquid-clustered Delta table, consider:

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE insurance_dev.mart.fact_premium_payment
# MAGIC ZORDER BY (policy_id);