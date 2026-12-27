# Databricks notebook source
# MAGIC %md
# MAGIC 4. Complete practical implementation
# MAGIC
# MAGIC Step 1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable
import time

print("Step 69 - Liquid Clustering")
print("Spark version:", spark.version)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 2 – Configure a separate practice table

# COMMAND ----------

CLUSTER_TABLE = (
    "insurance_dev.operations."
    "delta_liquid_clustering_demo"
)

print("Practice table:", CLUSTER_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC Check whether it already exists:

# COMMAND ----------

table_exists = spark.catalog.tableExists(
    CLUSTER_TABLE
)

print("Table exists:", table_exists)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 3 – Create sample insurance payment data

# COMMAND ----------

sample_df = (

    spark.range(0, 100000)

    .withColumnRenamed(
        "id",
        "payment_id"
    )

    .withColumn(
        "policy_id",
        (F.col("payment_id") % 1000) + 1000
    )

    .withColumn(
        "customer_id",
        (F.col("payment_id") % 5000) + 500
    )

    .withColumn(
        "amount",
        (F.col("payment_id") % 20 + 1) * 1000
    )

    .withColumn(
        "payment_date",
        F.date_add(
            F.to_date(F.lit("2026-01-01")),
            (F.col("payment_id") % 365).cast("int")
        )
    )

    .withColumn(
        "payment_status",
        F.when(
            F.col("payment_id") % 3 == 0,
            "PENDING"
        ).otherwise("SUCCESS")
    )

    .withColumn(
        "currency",
        F.lit("INR")
    )
)

display(sample_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 4 – Verify sample data

# COMMAND ----------

sample_df.agg(
    F.count("*").alias("total_records"),
    F.countDistinct("payment_id").alias(
        "unique_payment_ids"
    ),
    F.min("payment_date").alias("minimum_date"),
    F.max("payment_date").alias("maximum_date")
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 5 – Create the Liquid Clustered Delta table

# COMMAND ----------

if not spark.catalog.tableExists(CLUSTER_TABLE):

    spark.sql(f"""
        CREATE TABLE {CLUSTER_TABLE}
        (
            payment_id BIGINT,
            policy_id BIGINT,
            customer_id BIGINT,
            amount BIGINT,
            payment_date DATE,
            payment_status STRING,
            currency STRING
        )
        USING DELTA
        CLUSTER BY (policy_id, payment_date)
    """)

    print("Liquid Clustered table created")

else:

    print(
        "Table already exists. "
        "Existing data preserved."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6 – Insert records into the table

# COMMAND ----------

current_count = (
    spark.table(CLUSTER_TABLE).count()
)

if current_count == 0:

    (
        sample_df

        .select(
            "payment_id",
            "policy_id",
            "customer_id",
            "amount",
            "payment_date",
            "payment_status",
            "currency"
        )

        .write

        .format("delta")

        .mode("append")

        .saveAsTable(CLUSTER_TABLE)
    )

    print("100,000 records inserted")

else:

    print(
        "Existing records preserved. "
        "No additional sample records inserted."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Validate:

# COMMAND ----------

spark.table(CLUSTER_TABLE).agg(
    F.count("*").alias("total_records"),
    F.countDistinct("payment_id").alias(
        "unique_payment_ids"
    )
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7 – Inspect table clustering configuration

# COMMAND ----------

display(
    spark.sql(f"""
        DESCRIBE DETAIL {CLUSTER_TABLE}
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect extended table information:

# COMMAND ----------

spark.sql(
    f"DESCRIBE TABLE EXTENDED {CLUSTER_TABLE}"
).show(100, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Also inspect table properties:

# COMMAND ----------

spark.sql(
    f"SHOW TBLPROPERTIES {CLUSTER_TABLE}"
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8 – Execute OPTIMIZE

# COMMAND ----------

optimize_result = spark.sql(f"""
    OPTIMIZE {CLUSTER_TABLE}
""")

display(optimize_result)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9 – Verify the OPTIMIZE operation

# COMMAND ----------

history_df = spark.sql(f"""
    DESCRIBE HISTORY {CLUSTER_TABLE}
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
# MAGIC Check the latest OPTIMIZE transaction:

# COMMAND ----------

display(
    history_df.filter(
        F.col("operation") == "OPTIMIZE"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10 – Run business queries
# MAGIC
# MAGIC
# MAGIC Query A: Payments for one policy

# COMMAND ----------

policy_query = (

    spark.table(CLUSTER_TABLE)

    .filter(
        F.col("policy_id") == 1050
    )

    .select(
        "payment_id",
        "policy_id",
        "customer_id",
        "amount",
        "payment_date"
    )
)

policy_query.explain("formatted")

display(policy_query)

# COMMAND ----------

# MAGIC %md
# MAGIC Query B: Payments for a date range

# COMMAND ----------

date_query = (

    spark.table(CLUSTER_TABLE)

    .filter(
        (F.col("payment_date") >= "2026-06-01") &
        (F.col("payment_date") < "2026-07-01")
    )
)

date_query.explain("formatted")

display(date_query)

# COMMAND ----------

# MAGIC %md
# MAGIC Query C: Policy payments for a date range

# COMMAND ----------

combined_query = (

    spark.table(CLUSTER_TABLE)

    .filter(
        (F.col("policy_id") == 1050) &
        (F.col("payment_date") >= "2026-06-01") &
        (F.col("payment_date") < "2026-07-01")
    )
)

display(combined_query)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11 – Measure query execution time

# COMMAND ----------

def measure_query(df, query_name):

    start = time.perf_counter()

    result_count = df.count()

    duration = time.perf_counter() - start

    print("Query:", query_name)
    print("Records:", result_count)
    print("Duration:", round(duration, 4), "seconds")

    return duration

# COMMAND ----------

# MAGIC %md
# MAGIC Execute

# COMMAND ----------

policy_time = measure_query(
    policy_query,
    "Policy filter"
)

date_time = measure_query(
    date_query,
    "Payment date filter"
)

combined_time = measure_query(
    combined_query,
    "Policy and date filter"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12 – Validate business data

# COMMAND ----------

display(
    spark.table(CLUSTER_TABLE).agg(
        F.count("*").alias("total_records"),

        F.countDistinct("payment_id").alias(
            "unique_payment_ids"
        ),

        F.sum("amount").alias(
            "total_payment_amount"
        ),

        F.min("payment_date").alias(
            "minimum_payment_date"
        ),

        F.max("payment_date").alias(
            "maximum_payment_date"
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13 – Change clustering columns
# MAGIC
# MAGIC On supported Delta tables, you can update the clustering definition:

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE insurance_dev.operations.delta_liquid_clustering_demo
# MAGIC CLUSTER BY (policy_id, customer_id);

# COMMAND ----------

# MAGIC %md
# MAGIC Then run:

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE insurance_dev.operations.delta_liquid_clustering_demo;