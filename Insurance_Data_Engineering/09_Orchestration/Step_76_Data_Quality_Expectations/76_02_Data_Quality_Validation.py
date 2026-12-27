# Databricks notebook source
# MAGIC %md
# MAGIC Cell 1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 2 – Bronze source count

# COMMAND ----------

bronze_df = spark.read.table(
    "insurance_dev.bronze.premium_details_raw"
)

print("Bronze Count:", bronze_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 3 – Validate all expectation tables

# COMMAND ----------

tables = [
    "fwd_premium_expect_warn",
    "fwd_premium_expect_drop",
    "fwd_premium_expect_fail",
    "fwd_premium_expect_all",
    "fwd_premium_expect_all_drop",
    "fwd_premium_expect_all_fail"
]

for table in tables:

    table_name = f"insurance_dev.silver.{table}"

    try:

        df = spark.read.table(table_name)

        print(table, ":", df.count())

    except Exception as e:

        print(table, ": VALIDATION FAILED")
        print(str(e))

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 4 – Data quality summary

# COMMAND ----------

bronze_df.select(

    F.count("*").alias("total_records"),

    F.count_if(
        F.col("payment_id").isNull()
    ).alias("invalid_payment_id"),

    F.count_if(
        F.col("policy_id").isNull()
    ).alias("invalid_policy_id"),

    F.count_if(
        F.col("amount").isNull()
        | (F.col("amount") < 0)
    ).alias("invalid_amount"),

    F.count_if(
        F.expr(
            "try_cast(payment_date AS DATE) IS NULL"
        )
    ).alias("invalid_payment_date"),

    F.count_if(
        F.col("currency").isNull()
        | (F.length(F.trim(F.col("currency"))) != 3)
    ).alias("invalid_currency")

).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 5 – Expected output
# MAGIC
# MAGIC Materialized view	Expected count
# MAGIC
# MAGIC fwd_premium_expect_warn	962
# MAGIC
# MAGIC fwd_premium_expect_drop	962
# MAGIC
# MAGIC fwd_premium_expect_fail	962
# MAGIC
# MAGIC fwd_premium_expect_all	962
# MAGIC
# MAGIC fwd_premium_expect_all_drop	962
# MAGIC
# MAGIC fwd_premium_expect_all_fail	962

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Pipeline event log and expectation metrics

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     timestamp,
# MAGIC     event_type,
# MAGIC     details
# MAGIC FROM event_log(
# MAGIC     TABLE(insurance_dev.silver.fwd_premium_expect_all_drop)
# MAGIC )
# MAGIC WHERE event_type = 'flow_progress'
# MAGIC ORDER BY timestamp DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Extract data quality metrics

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     timestamp,
# MAGIC
# MAGIC     details:flow_progress.data_quality.expectations
# MAGIC         AS expectation_metrics,
# MAGIC
# MAGIC     details:flow_progress.data_quality.dropped_records
# MAGIC         AS dropped_records
# MAGIC
# MAGIC FROM event_log(
# MAGIC     TABLE(insurance_dev.silver.fwd_premium_expect_all_drop)
# MAGIC )
# MAGIC
# MAGIC WHERE event_type = 'flow_progress'
# MAGIC
# MAGIC ORDER BY timestamp DESC;