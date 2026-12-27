# Databricks notebook source
# MAGIC %md
# MAGIC Step 1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.functions import broadcast
import time

print("Step 71 - Broadcast Join and Shuffle Join")
print("Spark version:", spark.version)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 2 – Create customer dataset

# COMMAND ----------

customer_df = (
    spark.range(1, 10001)

    .withColumnRenamed("id", "customer_id")

    .withColumn(
        "customer_name",
        F.concat(
            F.lit("Customer_"),
            F.col("customer_id")
        )
    )

    .withColumn(
        "city",
        F.when(F.col("customer_id") % 4 == 0, "Pune")
         .when(F.col("customer_id") % 4 == 1, "Mumbai")
         .when(F.col("customer_id") % 4 == 2, "Chennai")
         .otherwise("Bangalore")
    )

    .withColumn(
        "customer_segment",
        F.when(
            F.col("customer_id") % 3 == 0,
            "Premium"
        ).otherwise("Standard")
    )
)

display(customer_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 3 – Create policy dataset

# COMMAND ----------

policy_df = (
    spark.range(1, 500001)

    .withColumnRenamed("id", "policy_id")

    .withColumn(
        "customer_id",
        (F.col("policy_id") % 10000) + 1
    )

    .withColumn(
        "premium_amount",
        (F.col("policy_id") % 20 + 1) * 1000
    )

    .withColumn(
        "policy_type",
        F.when(
            F.col("policy_id") % 3 == 0,
            "Health"
        ).when(
            F.col("policy_id") % 3 == 1,
            "Life"
        ).otherwise("Motor")
    )

    .withColumn(
        "policy_status",
        F.when(
            F.col("policy_id") % 4 == 0,
            "PENDING"
        ).otherwise("ACTIVE")
    )
)

display(policy_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 4 – Validate both datasets

# COMMAND ----------

print("Customer count:", customer_df.count())
print("Policy count:", policy_df.count())

print(
    "Unique customers:",
    customer_df.select("customer_id").distinct().count()
)

print(
    "Unique policy IDs:",
    policy_df.select("policy_id").distinct().count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Implement Shuffle Join
# MAGIC
# MAGIC Step 5 – Understand why shuffle is needed

# COMMAND ----------

shuffle_join_df = (

    customer_df.hint("merge")

    .join(
        policy_df.hint("merge"),
        on="customer_id",
        how="inner"
    )

    .select(
        "customer_id",
        "customer_name",
        "city",
        "customer_segment",
        "policy_id",
        "premium_amount",
        "policy_type",
        "policy_status"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6 – Inspect the physical execution plan

# COMMAND ----------

shuffle_join_df.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7 – Execute the Shuffle Join

# COMMAND ----------

shuffle_count = shuffle_join_df.count()

print("Shuffle Join records:", shuffle_count)

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Implement Broadcast Join
# MAGIC
# MAGIC Step 8 – Broadcast the small customer dataset

# COMMAND ----------

broadcast_join_df = (

    broadcast(customer_df)

    .join(
        policy_df,
        on="customer_id",
        how="inner"
    )

    .select(
        "customer_id",
        "customer_name",
        "city",
        "customer_segment",
        "policy_id",
        "premium_amount",
        "policy_type",
        "policy_status"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9 – Inspect the Broadcast Join execution plan

# COMMAND ----------

broadcast_join_df.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10 – Execute the Broadcast Join

# COMMAND ----------

broadcast_count = broadcast_join_df.count()

print("Broadcast Join records:", broadcast_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11 – Validate both results

# COMMAND ----------

assert shuffle_count == broadcast_count

print("Validation passed")
print("Both join strategies returned the same record count.")

# COMMAND ----------

# MAGIC %md
# MAGIC For stronger validation, compare business aggregates

# COMMAND ----------

shuffle_summary = shuffle_join_df.agg(
    F.count("*").alias("total_records"),
    F.sum("premium_amount").alias("total_premium")
)

broadcast_summary = broadcast_join_df.agg(
    F.count("*").alias("total_records"),
    F.sum("premium_amount").alias("total_premium")
)

display(shuffle_summary)
display(broadcast_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Compare execution time
# MAGIC
# MAGIC
# MAGIC Step 12 – Create a benchmark function

# COMMAND ----------

def benchmark_join(df, name):

    start = time.perf_counter()

    result = df.agg(
        F.count("*").alias("records"),
        F.sum("premium_amount").alias("total_premium")
    ).collect()[0]

    duration = time.perf_counter() - start

    print("Join strategy:", name)
    print("Records:", result["records"])
    print("Total premium:", result["total_premium"])
    print("Duration:", round(duration, 4), "seconds")

    return duration

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13 – Run both benchmarks

# COMMAND ----------

shuffle_time = benchmark_join(
    shuffle_join_df,
    "Shuffle Join"
)

broadcast_time = benchmark_join(
    broadcast_join_df,
    "Broadcast Join"
)

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Understand automatic Broadcast Join

# COMMAND ----------

try:
    value = spark.conf.get(
        "spark.sql.autoBroadcastJoinThreshold"
    )
    print("Auto Broadcast Join Threshold:", value)

except Exception as e:
    print("Configuration is platform-managed.")
    print("Actual value is not accessible on Serverless.")

# COMMAND ----------

# MAGIC %md
# MAGIC You may see a value such as:

# COMMAND ----------

# 10485760

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect table statistics where applicable:

# COMMAND ----------

customer_df.explain("cost")