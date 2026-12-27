# Databricks notebook source
# MAGIC %md
# MAGIC Step 1 – Import libraries and configure the demo

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.functions import broadcast
import time

print("Spark version:", spark.version)

# COMMAND ----------

# MAGIC %md
# MAGIC Set the demo configurations:

# COMMAND ----------

# On serverless compute, AQE is always enabled and its configuration is
# locked: the skew join settings and the broadcast join threshold cannot be
# changed here. Run this demo on a classic cluster to toggle those settings.
spark.conf.set(
    "spark.sql.shuffle.partitions",
    "8"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 2 – Generate the skewed payment dataset

# COMMAND ----------

payments_skewed = (

    spark.range(1, 500001)

    .withColumnRenamed(
        "id",
        "payment_id"
    )

    .withColumn(
        "policy_id",
        F.when(
            F.col("payment_id") <= 400000,
            F.lit(9999)
        ).otherwise(
            (F.col("payment_id") % 1000) + 1000
        )
    )

    .withColumn(
        "amount",
        (F.col("payment_id") % 20 + 1) * 1000
    )

    .withColumn(
        "payment_status",
        F.when(
            F.col("payment_id") % 3 == 0,
            "PENDING"
        ).otherwise("SUCCESS")
    )
)

display(payments_skewed.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 3 – Create the policy lookup dataset

# COMMAND ----------

policy_lookup = (

    spark.range(1000, 2000)

    .withColumnRenamed(
        "id",
        "policy_id"
    )

    .unionByName(
        spark.createDataFrame(
            [(9999,)],
            ["policy_id"]
        )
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
)

display(policy_lookup)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 4 – Validate the skew

# COMMAND ----------

display(
    payments_skewed
    .groupBy("policy_id")
    .count()
    .orderBy(F.desc("count"))
    .limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate the overall count:

# COMMAND ----------

print(
    "Total payment records:",
    payments_skewed.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Reproduce the Shuffle Join problem
# MAGIC
# MAGIC
# MAGIC Step 5 – Prepare the join

# COMMAND ----------

payments_repartitioned = (
    payments_skewed
    .repartition(8, "policy_id")
)

policies_repartitioned = (
    policy_lookup
    .repartition(8, "policy_id")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6 – Create a controlled Sort Merge Join

# COMMAND ----------

normal_join = (

    payments_repartitioned.hint("merge")

    .join(
        policies_repartitioned.hint("merge"),
        on="policy_id",
        how="inner"
    )

    .select(
        "payment_id",
        "policy_id",
        "amount",
        "payment_status",
        "policy_type"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7 – Inspect the initial execution plan

# COMMAND ----------

normal_join.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8 – Execute the join

# COMMAND ----------

normal_start = time.perf_counter()

normal_count = normal_join.count()

normal_duration = time.perf_counter() - normal_start

print("Normal join count:", normal_count)
print("Normal join time:", round(normal_duration, 4))

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Compare execution with AQE disabled and enabled
# MAGIC
# MAGIC Step 9 – Run the baseline without AQE

# COMMAND ----------

# Note: AQE cannot be disabled on serverless compute (it is always on and
# this config is locked), so this baseline runs with AQE enabled. Use a
# classic cluster for a true AQE-disabled baseline.
baseline_join = (

    payments_skewed
    .hint("merge")

    .join(
        policy_lookup.hint("merge"),
        on="policy_id",
        how="inner"
    )
)

baseline_join.explain("formatted")

baseline_start = time.perf_counter()

baseline_count = baseline_join.count()

baseline_duration = time.perf_counter() - baseline_start

print("AQE disabled count:", baseline_count)
print("AQE disabled duration:", round(baseline_duration, 4))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10 – Enable AQE and execute again

# COMMAND ----------

# Note: AQE (including skew join handling) is always enabled on serverless
# compute and these configs are locked, so no enabling is needed here.
adaptive_join = (

    payments_skewed
    .hint("merge")

    .join(
        policy_lookup.hint("merge"),
        on="policy_id",
        how="inner"
    )
)

adaptive_join.explain("formatted")

adaptive_start = time.perf_counter()

adaptive_count = adaptive_join.count()

adaptive_duration = time.perf_counter() - adaptive_start

print("AQE enabled count:", adaptive_count)
print("AQE enabled duration:", round(adaptive_duration, 4))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11 – Validate both results

# COMMAND ----------

assert baseline_count == adaptive_count == 500000

print("Both executions returned the same records.")

# COMMAND ----------

# MAGIC %md
# MAGIC Compare the timings:

# COMMAND ----------

print("AQE disabled:", round(baseline_duration, 4), "seconds")
print("AQE enabled:", round(adaptive_duration, 4), "seconds")

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Understand the three main AQE optimizations

# COMMAND ----------

aqe_settings = [
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.skewJoin.enabled",
    "spark.sql.adaptive.coalescePartitions.enabled",
    "spark.sql.adaptive.autoBroadcastJoinThreshold",
    "spark.sql.adaptive.skewJoin.skewedPartitionFactor",
    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes"
]

for setting in aqe_settings:

    try:
        value = spark.conf.get(setting)
        print(f"{setting} = {value}")

    except Exception:
        print(f"{setting} = Platform-managed / Not readable")

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Alternative technique – Salting
# MAGIC
# MAGIC Important correction to the lookup dataset

# COMMAND ----------

policy_lookup = (

    spark.range(1000, 2001)

    .withColumnRenamed("id", "policy_id")

    .unionByName(
        spark.createDataFrame(
            [(9999,)],
            "policy_id LONG"
        )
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
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12 – Add salt to the payment records

# COMMAND ----------

SALT_BUCKETS = 8

payments_salted = (

    payments_skewed

    .withColumn(
        "salt",
        F.when(
            F.col("policy_id") == 9999,
            F.pmod(
                F.xxhash64("payment_id"),
                F.lit(SALT_BUCKETS)
            ).cast("int")
        ).otherwise(F.lit(0))
    )
)

display(
    payments_salted
    .groupBy("policy_id", "salt")
    .count()
    .orderBy("policy_id", "salt")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13 – Replicate the hot lookup key

# COMMAND ----------

policy_lookup_salted = (

    policy_lookup

    .withColumn(
        "salt_values",
        F.when(
            F.col("policy_id") == 9999,
            F.sequence(
                F.lit(0),
                F.lit(SALT_BUCKETS - 1)
            )
        ).otherwise(
            F.array(F.lit(0))
        )
    )

    .withColumn(
        "salt",
        F.explode("salt_values")
    )

    .drop("salt_values")
)

display(
    policy_lookup_salted
    .filter(F.col("policy_id") == 9999)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 14 – Perform the salted join

# COMMAND ----------

salted_join = (

    payments_salted.hint("merge")

    .join(
        policy_lookup_salted.hint("merge"),
        on=["policy_id", "salt"],
        how="inner"
    )

    .select(
        "payment_id",
        "policy_id",
        "amount",
        "payment_status",
        "policy_type"
    )
)

salted_join.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute and validate:

# COMMAND ----------

salted_count = salted_join.count()

print("Salted join records:", salted_count)

assert salted_count == 500000

print("Salting validation passed.")