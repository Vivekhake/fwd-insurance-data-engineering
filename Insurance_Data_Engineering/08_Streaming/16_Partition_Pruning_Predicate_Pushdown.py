# Databricks notebook source
# MAGIC %md
# MAGIC 4. Create the practice tables
# MAGIC
# MAGIC
# MAGIC Step 1 – Define table names

# COMMAND ----------

PARTITIONED_TABLE = (
    "insurance_dev.operations."
    "delta_partition_pruning_demo"
)

NON_PARTITIONED_TABLE = (
    "insurance_dev.operations."
    "delta_no_partition_demo"
)

print(PARTITIONED_TABLE)
print(NON_PARTITIONED_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 2 – Generate sample payment records

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import DataFrame
import time

payment_df = (
    spark.range(0, 120000)

    .withColumnRenamed("id", "payment_id")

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
        "payment_year",
        F.year("payment_date")
    )

    .withColumn(
        "payment_month",
        F.month("payment_date")
    )

    .withColumn(
        "payment_status",
        F.when(
            F.col("payment_id") % 3 == 0,
            "PENDING"
        ).otherwise("SUCCESS")
    )
)

display(payment_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 3 – Validate the sample data

# COMMAND ----------

payment_df.agg(
    F.count("*").alias("total_records"),
    F.countDistinct("payment_id").alias("unique_payments"),
    F.min("payment_date").alias("min_date"),
    F.max("payment_date").alias("max_date")
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 4 – Create the partitioned table
# MAGIC
# MAGIC

# COMMAND ----------

if not spark.catalog.tableExists(PARTITIONED_TABLE):

    (
        payment_df.write
        .format("delta")
        .mode("overwrite")
        .partitionBy(
            "payment_year",
            "payment_month"
        )
        .saveAsTable(PARTITIONED_TABLE)
    )

    print("Partitioned table created")

else:
    print(
        "Partitioned table already exists. "
        "Existing data preserved."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 5 – Create the non-partitioned comparison table

# COMMAND ----------

if not spark.catalog.tableExists(NON_PARTITIONED_TABLE):

    (
        payment_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(NON_PARTITIONED_TABLE)
    )

    print("Non-partitioned table created")

else:
    print(
        "Non-partitioned table already exists. "
        "Existing data preserved."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Inspect the partitioned table
# MAGIC
# MAGIC Step 6 – Describe table details

# COMMAND ----------

display(
    spark.sql(
        f"DESCRIBE DETAIL {PARTITIONED_TABLE}"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6 – Describe table details

# COMMAND ----------

display(
    spark.sql(
        f"DESCRIBE DETAIL {PARTITIONED_TABLE}"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect the table partitions:

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW PARTITIONS insurance_dev.operations.delta_partition_pruning_demo;

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Implement partition pruning
# MAGIC
# MAGIC
# MAGIC Step 7 – Query June 2026 payments

# COMMAND ----------

partitioned_query = (

    spark.table(PARTITIONED_TABLE)

    .filter(
        (F.col("payment_year") == 2026) &
        (F.col("payment_month") == 6)
    )

    .select(
        "payment_id",
        "policy_id",
        "customer_id",
        "amount",
        "payment_date",
        "payment_status"
    )
)

display(partitioned_query)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8 – Inspect the execution plan

# COMMAND ----------

partitioned_query.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9 – Run the same query on the non-partitioned table

# COMMAND ----------

non_partitioned_query = (

    spark.table(NON_PARTITIONED_TABLE)

    .filter(
        (F.col("payment_year") == 2026) &
        (F.col("payment_month") == 6)
    )

    .select(
        "payment_id",
        "policy_id",
        "customer_id",
        "amount",
        "payment_date",
        "payment_status"
    )
)

non_partitioned_query.explain("formatted")

display(non_partitioned_query)

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Implement predicate pushdown
# MAGIC
# MAGIC
# MAGIC Step 10 – Filter by payment amount

# COMMAND ----------

amount_query = (

    spark.table(NON_PARTITIONED_TABLE)

    .filter(
        F.col("amount") > 10000
    )

    .select(
        "payment_id",
        "policy_id",
        "amount",
        "payment_date"
    )
)

amount_query.explain("formatted")

display(amount_query)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11 – Combine partition filtering and predicate pushdown

# COMMAND ----------

combined_query = (

    spark.table(PARTITIONED_TABLE)

    .filter(
        (F.col("payment_year") == 2026) &
        (F.col("payment_month") == 6) &
        (F.col("amount") > 10000) &
        (F.col("payment_status") == "SUCCESS")
    )

    .select(
        "payment_id",
        "policy_id",
        "customer_id",
        "amount",
        "payment_date",
        "payment_status"
    )
)

combined_query.explain("formatted")

display(combined_query)

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Compare the two approaches
# MAGIC
# MAGIC
# MAGIC Step 12 – Compare record counts

# COMMAND ----------

partitioned_count = partitioned_query.count()

non_partitioned_count = non_partitioned_query.count()

print("Partitioned records:", partitioned_count)
print("Non-partitioned records:", non_partitioned_count)

assert partitioned_count == non_partitioned_count

print("Validation passed: both queries return equal counts.")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13 – Compare execution times

# COMMAND ----------

def benchmark_query(df, query_name):

    start_time = time.perf_counter()

    result_count = df.count()

    elapsed = time.perf_counter() - start_time

    print(f"Query: {query_name}")
    print(f"Records: {result_count}")
    print(f"Duration: {elapsed:.4f} seconds")

    return elapsed

# COMMAND ----------

# MAGIC %md
# MAGIC Run:

# COMMAND ----------

partitioned_time = benchmark_query(
    partitioned_query,
    "Partitioned table - June payments"
)

non_partitioned_time = benchmark_query(
    non_partitioned_query,
    "Non-partitioned table - June payments"
)

print("Partitioned duration:", partitioned_time)
print("Non-partitioned duration:", non_partitioned_time)