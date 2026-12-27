# Databricks notebook source
# MAGIC %md
# MAGIC Cell 1 – Read Bronze table

# COMMAND ----------

bronze_df = spark.read.table(
    "insurance_dev.bronze.premium_details_raw"
)

display(bronze_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 2 – Bronze count

# COMMAND ----------

print("Bronze Count:", bronze_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 3 – Bronze schema

# COMMAND ----------

bronze_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 4 – Read Silver table

# COMMAND ----------

silver_df = spark.read.table(
    "insurance_dev.silver.fwd_premium_silver_sdp_demo"
)

display(silver_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 5 – Silver count

# COMMAND ----------

print("Silver Count:", silver_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 6 – Silver schema

# COMMAND ----------

silver_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 7 – Bronze vs Silver reconciliation

# COMMAND ----------

bronze_count = bronze_df.count()
silver_count = silver_df.count()

rejected_count = bronze_count - silver_count

quality_percentage = (
    silver_count / bronze_count * 100
    if bronze_count > 0 else 0
)

print("Bronze Count:", bronze_count)
print("Silver Count:", silver_count)
print("Rejected Count:", rejected_count)
print("Quality Percentage:", quality_percentage)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 8 – Duplicate validation

# COMMAND ----------

from pyspark.sql import functions as F

duplicate_df = (
    silver_df
    .groupBy("payment_id")
    .count()
    .filter(F.col("count") > 1)
)

display(duplicate_df)

print("Duplicate Payment IDs:", duplicate_df.count())