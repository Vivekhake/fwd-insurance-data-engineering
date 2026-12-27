# Databricks notebook source
# MAGIC %md
# MAGIC Step 12.1 – Define paths

# COMMAND ----------

source_path = (
    "/Volumes/insurance_dev/landing/"
    "incoming_files/schema_evolution/customer"
)

checkpoint_path = (
    "/Volumes/insurance_dev/operations/"
    "checkpoints/customer_schema_evolution"
)

schema_path = (
    "/Volumes/insurance_dev/operations/"
    "schema_tracking/customer_schema_evolution"
)

target_table = (
    "insurance_dev.bronze.customer_schema_evolution"
)

# COMMAND ----------

dbutils.fs.mkdirs(source_path)

dbutils.fs.mkdirs(checkpoint_path)

dbutils.fs.mkdirs(schema_path)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12.2 – Prepare initial source file

# COMMAND ----------

existing_file = (
    "/Volumes/insurance_dev/landing/"
    "incoming_files/incremental/customer/"
    "customer_incremental.csv"
)

dbutils.fs.cp(
    existing_file,
    f"{source_path}/customer_v1.csv"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12.3 – Create reusable Auto Loader function

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    current_timestamp
)

def read_autoloader():

    return (
        spark.readStream

        .format("cloudFiles")

        .option("cloudFiles.format", "csv")

        .option("header", True)

        .option(
            "cloudFiles.inferColumnTypes",
            False
        )

        .option(
            "cloudFiles.schemaLocation",
            schema_path
        )

        .option(
            "cloudFiles.schemaEvolutionMode",
            "addNewColumns"
        )

        .option(
            "rescuedDataColumn",
            "_rescued_data"
        )

        .load(source_path)

        .withColumn(
            "_source_file",
            col("_metadata.file_path")
        )

        .withColumn(
            "_ingestion_timestamp",
            current_timestamp()
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12.4 – Create reusable writing function

# COMMAND ----------

def run_ingestion():

    stream_df = read_autoloader()

    query = (
        stream_df.writeStream

        .format("delta")

        .outputMode("append")

        .option(
            "checkpointLocation",
            checkpoint_path
        )

        .option(
            "mergeSchema",
            True
        )

        .trigger(availableNow=True)

        .toTable(target_table)
    )

    query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12.5 – Execute initial ingestion

# COMMAND ----------

run_ingestion()

# COMMAND ----------

# MAGIC %md
# MAGIC Verify

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE TABLE
# MAGIC insurance_dev.bronze.customer_schema_evolution;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT COUNT(*) AS total_records
# MAGIC FROM insurance_dev.bronze.customer_schema_evolution;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12.6 – Generate a new customer CSV file

# COMMAND ----------

import pandas as pd

customer_pdf = pd.read_csv(
    existing_file,
    dtype=str,
    keep_default_na=False
)

customer_pdf["customer_type"] = "PREMIUM"

customer_pdf["nationality"] = "Singapore"

customer_pdf.to_csv(
    f"{source_path}/customer_v2.csv",
    index=False
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify the new file:

# COMMAND ----------

display(dbutils.fs.ls(source_path))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12.7 – Execute ingestion again

# COMMAND ----------

# DBTITLE 1,Step 12.7 – Execute ingestion again
try:
    run_ingestion()
except Exception:
    # New columns trigger a one-time schema-evolution failure;
    # retrying picks up the evolved schema and completes the batch.
    run_ingestion()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12.8 – Restart ingestion

# COMMAND ----------

run_ingestion()

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Verify schema evolution

# COMMAND ----------

# MAGIC %md
# MAGIC Check actual records:

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     customer_type,
# MAGIC     nationality,
# MAGIC     _source_file
# MAGIC FROM insurance_dev.bronze.customer_schema_evolution;

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Verify record count

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT COUNT(*) AS total_records
# MAGIC FROM insurance_dev.bronze.customer_schema_evolution;

# COMMAND ----------

# MAGIC %md
# MAGIC [ ] Create schema evolution notebook
# MAGIC [ ] Define separate source and checkpoint paths
# MAGIC [ ] Prepare initial customer file
# MAGIC [ ] Create Auto Loader reading function
# MAGIC [ ] Configure addNewColumns
# MAGIC [ ] Configure mergeSchema
# MAGIC [ ] Execute initial ingestion
# MAGIC [ ] Verify original schema
# MAGIC [ ] Generate file with two new columns
# MAGIC [ ] Execute ingestion and observe schema change
# MAGIC [ ] Restart ingestion
# MAGIC [ ] Verify updated schema
# MAGIC [ ] Verify four total records