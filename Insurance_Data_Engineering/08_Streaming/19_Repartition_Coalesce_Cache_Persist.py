# Databricks notebook source
# MAGIC %md
# MAGIC Part A – Practical dataset creation
# MAGIC
# MAGIC Step 1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark import StorageLevel
import time

print("Spark version:", spark.version)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 2 – Create insurance payment records
# MAGIC
# MAGIC We will create 500,000 synthetic payment records.

# COMMAND ----------

payment_df = (

    spark.range(0, 500000)

    .withColumnRenamed(
        "id",
        "payment_id"
    )

    .withColumn(
        "policy_id",
        (F.col("payment_id") % 10000) + 1000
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

display(payment_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 3 – Check current partitions

# COMMAND ----------

print(
    "Current partitions:",
    payment_df
    .groupBy(F.spark_partition_id())
    .count()
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check total records:

# COMMAND ----------

print(
    "Total records:",
    payment_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Part B – Repartition
# MAGIC
# MAGIC For example:

# COMMAND ----------

payment_df.repartition(8)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 4 – Increase partitions

# COMMAND ----------

repartitioned_df = payment_df.repartition(8)

print(
    "Before:",
    payment_df
    .groupBy(F.spark_partition_id())
    .count()
    .count()
)

print(
    "After:",
    repartitioned_df
    .groupBy(F.spark_partition_id())
    .count()
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Expected:
# MAGIC     
# MAGIC After: 8

# COMMAND ----------

# MAGIC %md
# MAGIC Step 5 – Repartition by policy ID

# COMMAND ----------

policy_repartitioned_df = (

    payment_df

    .repartition(
        8,
        "policy_id"
    )
)

print(
    "Partitions:",
    policy_repartitioned_df
    .groupBy(F.spark_partition_id())
    .count()
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6 – Inspect the execution plan

# COMMAND ----------

policy_repartitioned_df.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7 – Validate the distribution

# COMMAND ----------

partition_distribution = (

    policy_repartitioned_df

    .groupBy(
        F.spark_partition_id().alias("partition_id")
    )

    .count()

    .orderBy("partition_id")
)

display(partition_distribution)

# COMMAND ----------

# MAGIC %md
# MAGIC Part C – Coalesce
# MAGIC
# MAGIC Example:

# COMMAND ----------

payment_df.coalesce(4)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8 – Reduce partitions

# COMMAND ----------

coalesced_df = (

    repartitioned_df

    .coalesce(2)
)

print(
    "Before coalesce:",
    repartitioned_df
    .groupBy(F.spark_partition_id())
    .count()
    .count()
)

print(
    "After coalesce:",
    coalesced_df
    .groupBy(F.spark_partition_id())
    .count()
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9 – Inspect the plan

# COMMAND ----------

coalesced_df.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10 – Compare partition distribution

# COMMAND ----------

display(
    coalesced_df

    .groupBy(
        F.spark_partition_id().alias("partition_id")
    )

    .count()

    .orderBy("partition_id")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Part D – Cache

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11 – Create a reusable transformed DataFrame

# COMMAND ----------

clean_payment_df = (

    payment_df

    .filter(
        F.col("amount") > 5000
    )

    .withColumn(
        "payment_category",
        F.when(
            F.col("amount") >= 15000,
            "HIGH"
        ).otherwise("NORMAL")
    )

    .select(
        "payment_id",
        "policy_id",
        "customer_id",
        "amount",
        "payment_date",
        "payment_status",
        "payment_category"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12 – Cache the DataFrame

# COMMAND ----------

cached_payment_df = clean_payment_df.cache()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13 – Materialize the cache

# COMMAND ----------

cached_count = cached_payment_df.count()

print(
    "Cached records:",
    cached_count
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 14 – Reuse the cached DataFrame
# MAGIC
# MAGIC
# MAGIC Report A – Premium collection:

# COMMAND ----------

premium_report = (

    cached_payment_df

    .filter(
        F.col("payment_status") == "SUCCESS"
    )

    .groupBy("payment_category")

    .agg(
        F.sum("amount").alias("total_collection"),
        F.count("*").alias("payment_count")
    )
)

display(premium_report)

# COMMAND ----------

# MAGIC %md
# MAGIC Report B – Pending payments:

# COMMAND ----------

pending_report = (

    cached_payment_df

    .filter(
        F.col("payment_status") == "PENDING"
    )

    .groupBy("policy_id")

    .agg(
        F.sum("amount").alias("pending_amount"),
        F.count("*").alias("pending_count")
    )
)

display(pending_report)

# COMMAND ----------

# MAGIC %md
# MAGIC Report C – Customer payment summary:

# COMMAND ----------

customer_report = (

    cached_payment_df

    .groupBy("customer_id")

    .agg(
        F.sum("amount").alias("customer_total"),
        F.count("*").alias("payment_count")
    )
)

display(customer_report)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15 – Inspect cache status

# COMMAND ----------

print(
    "Is cached:",
    cached_payment_df.is_cached
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 16 – Release the cache
# MAGIC
# MAGIC After all reports are complete:

# COMMAND ----------

cached_payment_df.unpersist()

print(
    "Cache released:",
    not cached_payment_df.is_cached
)

# COMMAND ----------

# MAGIC %md
# MAGIC Part E – Persist
# MAGIC
# MAGIC For example:

# COMMAND ----------

payment_df.persist(StorageLevel.MEMORY_AND_DISK)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 17 – Persist using MEMORY_AND_DISK

# COMMAND ----------

persisted_payment_df = (

    clean_payment_df

    .persist(
        StorageLevel.MEMORY_AND_DISK
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Materialize:

# COMMAND ----------

persisted_count = persisted_payment_df.count()

print(
    "Persisted records:",
    persisted_count
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 18 – Reuse persisted data

# COMMAND ----------

display(
    persisted_payment_df

    .groupBy("payment_status")

    .agg(
        F.count("*").alias("payment_count"),
        F.sum("amount").alias("total_amount")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 19 – Inspect and release

# COMMAND ----------

print(
    "Is persisted:",
    persisted_payment_df.is_cached
)

# COMMAND ----------

# MAGIC %md
# MAGIC Release it:

# COMMAND ----------

persisted_payment_df.unpersist()

print("Persisted data released.")

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Important storage levels

# COMMAND ----------

print(
    StorageLevel.MEMORY_ONLY
)

print(
    StorageLevel.MEMORY_AND_DISK
)

print(
    StorageLevel.DISK_ONLY
)

# COMMAND ----------

# MAGIC %md
# MAGIC Part F – Practical performance comparison
# MAGIC
# MAGIC 11. Compare repartition and coalesce

# COMMAND ----------

# MAGIC %md
# MAGIC Step 20 – Create a benchmark function

# COMMAND ----------

def benchmark_dataframe(df, name):

    start = time.perf_counter()

    result = (

        df

        .groupBy("payment_status")

        .agg(
            F.count("*").alias("records"),
            F.sum("amount").alias("total_amount")
        )

        .collect()
    )

    duration = time.perf_counter() - start

    print("Test:", name)
    print("Result:", result)
    print("Duration:", round(duration, 4), "seconds")

    return duration

# COMMAND ----------

# MAGIC %md
# MAGIC Step 21 – Run the comparisons

# COMMAND ----------

original_time = benchmark_dataframe(
    payment_df,
    "Original DataFrame"
)

repartition_time = benchmark_dataframe(
    payment_df.repartition(8),
    "Repartitioned DataFrame"
)

coalesce_time = benchmark_dataframe(
    payment_df.repartition(8).coalesce(2),
    "Coalesced DataFrame"
)

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Compare cache and no-cache execution
# MAGIC
# MAGIC
# MAGIC Step 22 – No-cache test

# COMMAND ----------

no_cache_start = time.perf_counter()

no_cache_result = (

    clean_payment_df

    .groupBy("payment_status")

    .agg(
        F.sum("amount").alias("total_amount")
    )

    .collect()
)

no_cache_time = time.perf_counter() - no_cache_start

print(
    "No-cache duration:",
    round(no_cache_time, 4)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23 – Cache test

# COMMAND ----------

cache_test_df = clean_payment_df.cache()

# Materialize before measuring reuse.
cache_test_df.count()

cache_start = time.perf_counter()

cache_result = (

    cache_test_df

    .groupBy("payment_status")

    .agg(
        F.sum("amount").alias("total_amount")
    )

    .collect()
)

cache_time = time.perf_counter() - cache_start

print(
    "Cached duration:",
    round(cache_time, 4)
)

cache_test_df.unpersist()