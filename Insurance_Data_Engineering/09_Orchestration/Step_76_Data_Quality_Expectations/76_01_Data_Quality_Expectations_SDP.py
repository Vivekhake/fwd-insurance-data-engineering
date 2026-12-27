# Databricks notebook source
# MAGIC %md
# MAGIC Cell 1 – Import libraries

# COMMAND ----------

from pyspark import pipelines as dp
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 2 – Define data quality rules

# COMMAND ----------

premium_rules = {
    "valid_payment_id": "payment_id IS NOT NULL",

    "valid_policy_id": "policy_id IS NOT NULL",

    "valid_amount": "amount IS NOT NULL AND amount >= 0",

    "valid_payment_date": "payment_date IS NOT NULL",

    "valid_currency": "currency IS NOT NULL AND LENGTH(currency) = 3"
}

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 3 – Common transformation function

# COMMAND ----------

def read_premium_data():

    return (
        spark.read.table(
            "insurance_dev.bronze.premium_details_raw"
        )
        .withColumn(
            "amount",
            F.expr("try_cast(amount AS DECIMAL(18,2))")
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
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 4 – Expect (Warn)

# COMMAND ----------

@dp.materialized_view(
    name="fwd_premium_expect_warn"
)
@dp.expect(
    "valid_amount",
    "amount IS NOT NULL AND amount >= 0"
)
def fwd_premium_expect_warn():

    return read_premium_data()

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 5 – Expect or Drop

# COMMAND ----------

@dp.materialized_view(
    name="fwd_premium_expect_drop"
)
@dp.expect_or_drop(
    "valid_amount",
    "amount IS NOT NULL AND amount >= 0"
)
def fwd_premium_expect_drop():

    return read_premium_data()

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 6 – Expect or Fail

# COMMAND ----------

@dp.materialized_view(
    name="fwd_premium_expect_fail"
)
@dp.expect_or_fail(
    "valid_payment_id",
    "payment_id IS NOT NULL"
)
def fwd_premium_expect_fail():

    return read_premium_data()

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 7 – Expect All

# COMMAND ----------

@dp.materialized_view(
    name="fwd_premium_expect_all"
)
@dp.expect_all(premium_rules)
def fwd_premium_expect_all():

    return read_premium_data()

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 8 – Expect All or Drop

# COMMAND ----------

@dp.materialized_view(
    name="fwd_premium_expect_all_drop"
)
@dp.expect_all_or_drop(premium_rules)
def fwd_premium_expect_all_drop():

    return read_premium_data()

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 9 – Expect All or Fail

# COMMAND ----------

@dp.materialized_view(
    name="fwd_premium_expect_all_fail"
)
@dp.expect_all_or_fail(premium_rules)
def fwd_premium_expect_all_fail():

    return read_premium_data()

# COMMAND ----------

# MAGIC %md
# MAGIC 4. How to execute Notebook 1
# MAGIC तुमचा existing pipeline वापरा:
# MAGIC
# MAGIC fwd_insurance_step75_sdp_demo
# MAGIC
# MAGIC Databricks मध्ये खालील steps follow करा:
# MAGIC 1. Open Jobs & Pipelines.
# MAGIC 2. Open fwd_insurance_step75_sdp_demo.
# MAGIC 3. Click Edit pipeline.
# MAGIC 4. Go to Source code.
# MAGIC 5. Add 76_01_Data_Quality_Expectations_SDP.
# MAGIC 6. Keep the existing Step 75 source notebook.
# MAGIC 7. Verify catalog insurance_dev.
# MAGIC 8. Verify target schema silver.
# MAGIC 9. Save pipeline configuration.
# MAGIC 10. Click Run pipeline.