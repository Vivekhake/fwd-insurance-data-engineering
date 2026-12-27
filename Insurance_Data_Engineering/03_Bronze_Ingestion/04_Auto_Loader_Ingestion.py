# Databricks notebook source
# MAGIC %md
# MAGIC Step 11.1 – Define paths

# COMMAND ----------

source_path = (
    "/Volumes/insurance_dev/landing/"
    "incoming_files/autoloader/customer"
)

checkpoint_path = (
    "/Volumes/insurance_dev/operations/"
    "checkpoints/customer_autoloader"
)

schema_path = (
    "/Volumes/insurance_dev/operations/"
    "schema_tracking/customer_autoloader"
)

target_table = (
    "insurance_dev.bronze.customer_autoloader_raw"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11.2 – Create directories

# COMMAND ----------

dbutils.fs.mkdirs(source_path)

dbutils.fs.mkdirs(checkpoint_path)

dbutils.fs.mkdirs(schema_path)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11.3 – Prepare first incoming file

# COMMAND ----------

existing_file = (
    "/Volumes/insurance_dev/landing/"
    "incoming_files/incremental/customer/"
    "customer_incremental.csv"
)

dbutils.fs.cp(
    existing_file,
    f"{source_path}/customer_day_01.csv"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify

# COMMAND ----------

display(dbutils.fs.ls(source_path))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11.4 – Read data using Auto Loader

# COMMAND ----------

customer_stream_df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option(
        "cloudFiles.schemaLocation",
        schema_path
    )
    .option("header", True)
    .option(
        "cloudFiles.inferColumnTypes",
        False
    )
    .option(
        "cloudFiles.schemaEvolutionMode",
        "rescue"
    )
    .load(source_path)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify schema:

# COMMAND ----------

customer_stream_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Verify whether it is a streaming DataFrame:

# COMMAND ----------

print(customer_stream_df.isStreaming)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11.5 – Add ingestion metadata

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    lit,
    current_timestamp,
    current_date
)

bronze_stream_df = (
    customer_stream_df

    .withColumn(
        "_source_file",
        col("_metadata.file_path")
    )

    .withColumn(
        "_ingestion_timestamp",
        current_timestamp()
    )

    .withColumn(
        "_ingestion_date",
        current_date()
    )

    .withColumn(
        "_source_system",
        lit("DATABASE")
    )

    .withColumn(
        "_load_type",
        lit("INCREMENTAL")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11.6 – Write streaming data into Bronze

# COMMAND ----------

query = (
    bronze_stream_df.writeStream
    .format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        checkpoint_path
    )
    .trigger(availableNow=True)
    .toTable(target_table)
)

query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Verify first execution

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM insurance_dev.bronze.customer_autoloader_raw;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT COUNT(*) AS total_records
# MAGIC FROM insurance_dev.bronze.customer_autoloader_raw;

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Test duplicate ingestion prevention

# COMMAND ----------

query = (
    bronze_stream_df.writeStream
    .format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        checkpoint_path
    )
    .trigger(availableNow=True)
    .toTable(target_table)
)

query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC Verify the target count again.

# COMMAND ----------

# MAGIC     %sql
# MAGIC
# MAGIC SELECT COUNT(*) AS total_records
# MAGIC FROM insurance_dev.bronze.customer_autoloader_raw;

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Test new file arrival

# COMMAND ----------

dbutils.fs.cp(
    existing_file,
    f"{source_path}/customer_day_02.csv"
)