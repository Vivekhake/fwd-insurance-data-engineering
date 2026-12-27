# Databricks notebook source
# MAGIC %md
# MAGIC Step 10.1 – Create file processing control table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.file_processing_control
# MAGIC (
# MAGIC     dataset_name STRING,
# MAGIC     file_name STRING,
# MAGIC     file_path STRING,
# MAGIC     file_hash STRING,
# MAGIC     file_size_bytes BIGINT,
# MAGIC     target_table STRING,
# MAGIC     batch_id STRING,
# MAGIC     source_count BIGINT,
# MAGIC     target_count BIGINT,
# MAGIC     processing_status STRING,
# MAGIC     retry_count INT,
# MAGIC     start_time TIMESTAMP,
# MAGIC     end_time TIMESTAMP,
# MAGIC     error_message STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10.3 – Define incoming file path

# COMMAND ----------

import os
import hashlib
import uuid

file_path = (
    "/Volumes/insurance_dev/landing/"
    "incoming_files/incremental/customer/"
    "customer_incremental.csv"
)

dataset_name = "customer"

target_table = (
    "insurance_dev.bronze.customer_idempotency_test"
)

control_table = (
    "insurance_dev.operations.file_processing_control"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10.4 – Generate file hash

# COMMAND ----------

def generate_file_hash(file_path):

    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:

        for chunk in iter(
            lambda: file.read(1024 * 1024),
            b""
        ):

            sha256.update(chunk)

    return sha256.hexdigest()

# COMMAND ----------

file_hash = generate_file_hash(file_path)

file_name = os.path.basename(file_path)

file_size = os.path.getsize(file_path)

print("File Name:", file_name)
print("File Size:", file_size)
print("File Hash:", file_hash)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10.5 – Check whether the file is already processed

# COMMAND ----------

from pyspark.sql.functions import col

def is_file_processed(dataset_name, file_hash, target_table):

    processed_df = (
        spark.table(control_table)
        .filter(
            (col("dataset_name") == dataset_name) &
            (col("file_hash") == file_hash) &
            (col("target_table") == target_table) &
            (col("processing_status") == "SUCCESS")
        )
    )

    return processed_df.limit(1).count() > 0

# COMMAND ----------

if is_file_processed(
    dataset_name,
    file_hash,
    target_table
):

    print("File already processed")

else:

    print("New or incomplete file")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10.6 – Create reusable control table function

# COMMAND ----------

from datetime import datetime, timezone

def update_control(
    batch_id,
    status,
    source_count=None,
    target_count=None,
    error_message=None
):

    now = datetime.now(timezone.utc)

    control_schema = spark.table(control_table).schema

    control_data = [(
        dataset_name,
        file_name,
        file_path,
        file_hash,
        file_size,
        target_table,
        batch_id,
        source_count,
        target_count,
        status,
        0,
        now,
        now if status != "PROCESSING" else None,
        error_message
    )]

    control_df = spark.createDataFrame(
        control_data,
        schema=control_schema
    )

    control_df.createOrReplaceTempView(
        "file_control_input"
    )

    spark.sql(f"""
        MERGE INTO {control_table} AS t
        USING file_control_input AS s

        ON t.dataset_name = s.dataset_name
        AND t.file_hash = s.file_hash
        AND t.target_table = s.target_table

        WHEN MATCHED THEN UPDATE SET

            t.batch_id = s.batch_id,
            t.processing_status = s.processing_status,
            t.source_count = s.source_count,
            t.target_count = s.target_count,
            t.error_message = s.error_message,
            t.end_time = s.end_time,

            t.start_time = CASE
                WHEN s.processing_status = 'PROCESSING'
                THEN s.start_time
                ELSE t.start_time
            END,

            t.retry_count = CASE
                WHEN s.processing_status = 'PROCESSING'
                THEN t.retry_count + 1
                ELSE t.retry_count
            END

        WHEN NOT MATCHED THEN INSERT *
    """)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10.7 – Create reusable ingestion function

# COMMAND ----------

from pyspark.sql.functions import (
    lit,
    current_timestamp
)

def ingest_customer_file():

    batch_id = str(uuid.uuid4())

    source_count = None
    target_count = None

    if is_file_processed(
        dataset_name,
        file_hash,
        target_table
    ):

        print("SKIPPED: File already processed")

        return

    try:

        update_control(
            batch_id,
            "PROCESSING"
        )

        source_df = (
            spark.read
            .format("csv")
            .option("header", True)
            .option("inferSchema", False)
            .load(file_path)
        )

        source_count = source_df.count()

        bronze_df = (
            source_df

            .withColumn(
                "_file_hash",
                lit(file_hash)
            )

            .withColumn(
                "_source_file",
                lit(file_path)
            )

            .withColumn(
                "_batch_id",
                lit(batch_id)
            )

            .withColumn(
                "_ingestion_timestamp",
                current_timestamp()
            )
        )

        # Create empty target if not available

        if not spark.catalog.tableExists(target_table):

            (
                bronze_df.limit(0).write
                .format("delta")
                .mode("append")
                .saveAsTable(target_table)
            )

        bronze_df.createOrReplaceTempView(
            "customer_ingestion_input"
        )

        # Insert records only when the file
        # has not already been loaded

        spark.sql(f"""
            MERGE INTO {target_table} AS t
            USING customer_ingestion_input AS s

            ON t._file_hash = s._file_hash

            WHEN NOT MATCHED THEN
            INSERT *
        """)

        target_count = (
            spark.table(target_table)
            .filter(
                col("_file_hash") == file_hash
            )
            .count()
        )

        if source_count != target_count:

            raise RuntimeError(
                "File record count mismatch"
            )

        update_control(
            batch_id,
            "SUCCESS",
            source_count,
            target_count
        )

        print("SUCCESS")
        print("Source Count:", source_count)
        print("Target Count:", target_count)

    except Exception as e:

        update_control(
            batch_id,
            "FAILED",
            source_count,
            target_count,
            str(e)
        )

        raise

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Execute practical testing

# COMMAND ----------

ingest_customer_file()

# COMMAND ----------

# MAGIC %md
# MAGIC Test 2 – Execute the same file again

# COMMAND ----------

ingest_customer_file()

# COMMAND ----------

# MAGIC %md
# MAGIC Test 3 – Verify target record count

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT COUNT(*) AS total_records
# MAGIC FROM insurance_dev.bronze.customer_idempotency_test;

# COMMAND ----------

# MAGIC %md
# MAGIC Test 4 – Verify control table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     dataset_name,
# MAGIC     file_name,
# MAGIC     file_hash,
# MAGIC     source_count,
# MAGIC     target_count,
# MAGIC     processing_status,
# MAGIC     retry_count,
# MAGIC     error_message
# MAGIC FROM insurance_dev.operations.file_processing_control;

# COMMAND ----------

# MAGIC %md
# MAGIC Test 5 – Simulate control table failure recovery

# COMMAND ----------

spark.sql(f"""
    UPDATE {control_table}
    SET processing_status = 'FAILED'
    WHERE dataset_name = '{dataset_name}'
    AND file_hash = '{file_hash}'
    AND target_table = '{target_table}'
""")

# COMMAND ----------

ingest_customer_file()

# COMMAND ----------

# MAGIC %md
# MAGIC Verify the target count again.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT COUNT(*) AS total_records
# MAGIC FROM insurance_dev.bronze.customer_idempotency_test;

# COMMAND ----------

