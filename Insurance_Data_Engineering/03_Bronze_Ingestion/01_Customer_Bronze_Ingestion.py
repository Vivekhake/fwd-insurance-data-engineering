# Databricks notebook source
# MAGIC %md
# MAGIC Step 8.1 – Define source and target
# MAGIC Why are we defining source and target variables?
# MAGIC
# MAGIC To make the ingestion code configurable, reusable and easy to maintain.

# COMMAND ----------

source_path = (
    "/Volumes/insurance_dev/landing/"
    "source_files/database/customer/customer.csv"
)

target_table = "insurance_dev.bronze.customer_raw"

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8.2 – Define explicit Bronze schema
# MAGIC
# MAGIC Why are we defining all columns as StringType?
# MAGIC Bronze layer mein hum incorrect source values ko bhi preserve karna chahte hain.
# MAGIC
# MAGIC For example, if date_of_birth contains an invalid date, we want to retain that value and identify the error during Silver processing.
# MAGIC Why are we using nullable=True?
# MAGIC Even if a customer ID is missing, we want to capture that raw record in Bronze. Mandatory column validation will be performed in Silver.

# COMMAND ----------

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

customer_schema = StructType([

    StructField("customer_id", StringType(), True),
    StructField("customer_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("phone", StringType(), True),
    StructField("region", StringType(), True),
    StructField("date_of_birth", StringType(), True),
    StructField("status", StringType(), True),
    StructField("updated_at", StringType(), True)

])

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8.3 – Read source data
# MAGIC
# MAGIC Why are we using enforceSchema=False?
# MAGIC
# MAGIC When reading CSV files with headers and an explicit schema, this option allows Spark to validate the header against the specified schema rather than blindly applying column names by position.

# COMMAND ----------

customer_df = (
    spark.read
    .format("csv")
    .option("header", True)
    .option("enforceSchema", False)
    .schema(customer_schema)
    .load(source_path)
)

display(customer_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Check the source record count:

# COMMAND ----------

source_count = customer_df.count()

print("Source Record Count:", source_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8.4 – Add ingestion metadata columns

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    lit,
    current_timestamp,
    current_date
)

import uuid

batch_id = str(uuid.uuid4())

# COMMAND ----------

bronze_df = (
    customer_df

    .withColumn(
        "_source_system",
        lit("DATABASE")
    )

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
        "_batch_id",
        lit(batch_id)
    )

    .withColumn(
        "_load_type",
        lit("FULL")
    )
)

display(bronze_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8.5 – Write data into Bronze Delta table

# COMMAND ----------

(
    bronze_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(target_table)
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN insurance_dev.bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM insurance_dev.bronze.customer_raw;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8.7 – Verify Delta table properties

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE DETAIL insurance_dev.bronze.customer_raw;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8.8 – Check Delta transaction history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY insurance_dev.bronze.customer_raw;

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Source-to-target reconciliation

# COMMAND ----------

target_count = spark.table(target_table).count()

print("Source Count:", source_count)
print("Target Count:", target_count)

if source_count == target_count:

    print("Reconciliation PASSED")

else:

    raise RuntimeError(
        "Source and target record count mismatch"
    )