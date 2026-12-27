# Databricks notebook source
# MAGIC %md
# MAGIC Cell 1 – Import libraries

# COMMAND ----------

from pyspark import pipelines as dp
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 2 – Materialized view implementation

# COMMAND ----------

@dp.materialized_view(
    name="fwd_premium_silver_sdp_demo",
    comment="Cleaned FWD premium payment records"
)
def fwd_premium_silver_sdp_demo():

    bronze_df = spark.read.table(
        "insurance_dev.bronze.premium_details_raw"
    )

    silver_df = (
        bronze_df
        .select(
            "payment_id",
            "policy_id",
            "schedule_id",
            "amount",
            "currency",
            "payment_date",
            "updated_at",
            "_source_system",
            "_source_file",
            "_ingestion_timestamp",
            "_ingestion_date",
            "_batch_id",
            "_load_type"
        )
        .withColumn(
            "amount",
            F.col("amount").cast("decimal(18,2)")
        )
        .withColumn(
            "currency",
            F.upper(F.trim(F.col("currency")))
        )
        .withColumn(
            "payment_date",
            F.expr("try_cast(payment_date AS DATE)")
        )
        .withColumn(
            "updated_at",
            F.expr("try_cast(updated_at AS TIMESTAMP)")
        )
        .filter(
            F.col("payment_id").isNotNull()
            & F.col("policy_id").isNotNull()
            & F.col("amount").isNotNull()
            & (F.col("amount") >= 0)
            & F.col("payment_date").isNotNull()
        )
    )

    return silver_df