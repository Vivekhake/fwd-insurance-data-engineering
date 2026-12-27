# Databricks notebook source
# MAGIC %md
# MAGIC Step 17.1 – Read Silver cleaned data

# COMMAND ----------

customer_df = spark.table(
    "insurance_dev.silver.customer_cleaned"
)

display(customer_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 17.2 – Import libraries

# COMMAND ----------

from pyspark.sql.window import Window

from pyspark.sql.functions import col, row_number

# COMMAND ----------

# MAGIC %md
# MAGIC Step 17.3 – Create Window specification

# COMMAND ----------

window_spec = (
    Window
    .partitionBy("customer_id")
    .orderBy(
        col("updated_at").desc_nulls_last(),
        col("_ingestion_timestamp").desc_nulls_last()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 17.4 – Apply row_number()

# COMMAND ----------

ranked_df = customer_df.withColumn(
    "rn",
    row_number().over(window_spec)
)

display(ranked_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 2 latest records
# MAGIC Step 17.5 – Retrieve latest records

# COMMAND ----------

latest_df = (
    ranked_df
    .filter(col("rn") == 1)
    .drop("rn")
)

display(latest_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 17.6 – Separate older records

# COMMAND ----------

older_df = ranked_df.filter(
    col("rn") > 1
)

display(older_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 17.7 – Perform reconciliation

# COMMAND ----------

source_count = customer_df.count()
latest_count = latest_df.count()
older_count = older_df.count()

if source_count != latest_count + older_count:
    raise RuntimeError("Reconciliation failed")

remaining_duplicates = (
    latest_df.groupBy("customer_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

if remaining_duplicates > 0:
    raise RuntimeError("Duplicate keys detected")

print("Validation Successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 17.8 – Store latest records in Delta table

# COMMAND ----------

(
    latest_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "insurance_dev.silver.customer_deduplicated"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 17.9 – Store older records separately

# COMMAND ----------

(
    older_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "insurance_dev.operations.customer_duplicate_history"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Step 17 – Final output

# COMMAND ----------

print("Source Count:", source_count)

print(
    "Latest Records:",
    spark.table(
        "insurance_dev.silver.customer_deduplicated"
    ).count()
)

print(
    "Older Records:",
    spark.table(
        "insurance_dev.operations.customer_duplicate_history"
    ).count()
)

print("Remaining Duplicates:", remaining_duplicates)