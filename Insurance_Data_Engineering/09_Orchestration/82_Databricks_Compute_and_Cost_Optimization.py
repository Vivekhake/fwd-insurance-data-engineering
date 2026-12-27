# Databricks notebook source
# MAGIC %md
# MAGIC 3. Which compute should FWD use?

# COMMAND ----------

# MAGIC %md
# MAGIC 4. Understand Driver and Worker architecture

# COMMAND ----------

# MAGIC %md
# MAGIC What happens if the driver is overloaded?

# COMMAND ----------

df = spark.table(
    "insurance_dev.bronze.premium_details_raw"
)

all_records = df.collect()

# COMMAND ----------

# MAGIC %md
# MAGIC Prefer distributed operations:

# COMMAND ----------

df.groupBy("currency") \
  .count() \
  .show()

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Configure classic compute – practical walkthrough
# MAGIC
# MAGIC UI steps
# MAGIC
# MAGIC 1. Open Compute in Databricks.
# MAGIC
# MAGIC 2. Select Create compute.
# MAGIC
# MAGIC 3. Enter the cluster name.
# MAGIC
# MAGIC 4. Select a supported Databricks Runtime.
# MAGIC
# MAGIC 5. Select Standard access mode for a general-purpose data engineering workload, if compatible.
# MAGIC
# MAGIC 6. Select a worker instance type based on available cloud options.
# MAGIC
# MAGIC 7. Configure autoscaling.
# MAGIC
# MAGIC 8. Enable Photon if supported and beneficial.
# MAGIC
# MAGIC 9. Set auto-termination.
# MAGIC
# MAGIC 10. Create the compute resource.

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Autoscaling – how to reduce unnecessary compute

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Photon – accelerate Spark SQL and DataFrame operations

# COMMAND ----------

# MAGIC %md
# MAGIC Suppose we calculate premium totals by currency:

# COMMAND ----------

from pyspark.sql import functions as F

premium_df = spark.table(
    "insurance_dev.bronze.premium_details_raw"
)

premium_summary = (
    premium_df
    .groupBy("currency")
    .agg(
        F.count("*").alias("payment_count"),
        F.sum("amount").alias("total_premium")
    )
)

display(premium_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Spark performance optimization

# COMMAND ----------

# MAGIC %md
# MAGIC 8.1 Avoid reading unnecessary columns
# MAGIC
# MAGIC Less efficient:

# COMMAND ----------

df = spark.table(
    "insurance_dev.bronze.premium_details_raw"
)

df.count()

# COMMAND ----------

# MAGIC %md
# MAGIC More focused:

# COMMAND ----------

df = spark.table(
    "insurance_dev.bronze.premium_details_raw"
).select(
    "payment_id",
    "policy_id",
    "amount",
    "currency"
)

df.count()

# COMMAND ----------

# MAGIC %md
# MAGIC 8.2 Filter early

# COMMAND ----------

filtered_df = (
    spark.table(
        "insurance_dev.bronze.premium_details_raw"
    )
    .filter(F.col("currency") == "SGD")
    .select(
        "payment_id",
        "policy_id",
        "amount",
        "currency"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 8.3 Avoid unnecessary [shuffles](url)
# MAGIC
# MAGIC For example:

# COMMAND ----------

df.groupBy("policy_id") \
  .agg(F.sum("amount").alias("total_amount"))

# COMMAND ----------

# MAGIC %md
# MAGIC 8.4 Use Adaptive Query Execution

# COMMAND ----------

premium_summary.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC For a compatible classic Spark environment, you can inspect this setting:

# COMMAND ----------

# Inspect Adaptive Query Execution (AQE)

try:
    aqe_setting = spark.conf.get(
        "spark.sql.adaptive.enabled"
    )

    print("AQE Enabled:", aqe_setting)

except Exception as e:

    if "CONFIG_NOT_AVAILABLE" in str(e):

        print("Compute: Restricted configuration environment")
        print("AQE is automatically managed.")
        print("AQE configuration is not exposed.")

    else:
        raise

# COMMAND ----------

# MAGIC %md
# MAGIC For shuffle partition sizing, Databricks recommends considering automatic partition sizing:

# COMMAND ----------

spark.conf.set(
    "spark.sql.shuffle.partitions",
    "auto"
)

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Cache and persist – use only when useful

# COMMAND ----------

# Define Silver table

SILVER_TABLE = "insurance_dev.silver.premium_details"

# Validate table availability

if not spark.catalog.tableExists(SILVER_TABLE):

    print("ERROR: Silver table does not exist.")
    print("Expected table:", SILVER_TABLE)

    print("Available Silver tables:")

    spark.sql("""
        SHOW TABLES IN insurance_dev.silver
    """).show(truncate=False)

else:

    # Read Silver table

    silver_df = spark.table(SILVER_TABLE)

    # Validate record count

    print("Total Records:", silver_df.count())

    # Currency-wise aggregation

    print("Currency-wise Record Count:")

    silver_df.groupBy("currency").count().show()

    # Policy-wise aggregation

    print("Policy-wise Record Count:")

    silver_df.groupBy("policy_id").count().show()

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Monitor compute cost using system billing tables

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10.1 – View recent DBU usage

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     usage_date,
# MAGIC     sku_name,
# MAGIC     usage_unit,
# MAGIC     SUM(usage_quantity) AS total_usage
# MAGIC FROM system.billing.usage
# MAGIC WHERE usage_date >= current_date() - INTERVAL 30 DAYS
# MAGIC GROUP BY
# MAGIC     usage_date,
# MAGIC     sku_name,
# MAGIC     usage_unit
# MAGIC ORDER BY usage_date DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10.2 – View usage by job or cluster metadata

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     usage_date,
# MAGIC     sku_name,
# MAGIC     usage_metadata.job_id AS job_id,
# MAGIC     usage_metadata.cluster_id AS cluster_id,
# MAGIC     SUM(usage_quantity) AS total_usage
# MAGIC FROM system.billing.usage
# MAGIC WHERE usage_date >= current_date() - INTERVAL 30 DAYS
# MAGIC GROUP BY
# MAGIC     usage_date,
# MAGIC     sku_name,
# MAGIC     usage_metadata.job_id,
# MAGIC     usage_metadata.cluster_id
# MAGIC ORDER BY total_usage DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10.3 – View usage for a particular date

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     sku_name,
# MAGIC     SUM(usage_quantity) AS total_dbu
# MAGIC FROM system.billing.usage
# MAGIC WHERE usage_date = current_date()
# MAGIC GROUP BY sku_name
# MAGIC ORDER BY total_dbu DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10.4 – Understand estimated cost

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Practical FWD compute optimization exercise

# COMMAND ----------

# MAGIC %md
# MAGIC Your task
# MAGIC Use the following practical sequence:
# MAGIC 1. Select a representative FWD transformation.
# MAGIC 2. Run it on a supported compute configuration.
# MAGIC 3. Record execution time.
# MAGIC 4. Inspect the Spark execution plan.
# MAGIC 5. Check DBU usage where available.
# MAGIC 6. Change one setting at a time.
# MAGIC 7. Repeat the workload with equivalent input data.
# MAGIC 8. Compare execution time, resource usage and total cost.

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Production compute strategy for FWD