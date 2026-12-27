# Databricks notebook source
# MAGIC %md
# MAGIC Step 9.1 – Create source configuration table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.source_config
# MAGIC (
# MAGIC     dataset_name STRING,
# MAGIC     source_system STRING,
# MAGIC     source_path STRING,
# MAGIC     file_format STRING,
# MAGIC     target_table STRING,
# MAGIC     load_type STRING,
# MAGIC     is_active BOOLEAN
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9.2 – Insert source configurations

# COMMAND ----------

base_path = "/Volumes/insurance_dev/landing/source_files"

datasets = [
    ("customer", "database", "csv"),
    ("policy", "database", "csv"),
    ("insurance_product", "database", "csv"),
    ("agent", "database", "csv"),
    ("claims", "database", "csv"),
    ("campaign", "csv", "csv"),
    ("campaign_customer", "csv", "csv"),
    ("telecaller", "csv", "csv"),
    ("telecaller_activity", "csv", "csv"),
    ("premium_details", "api", "json"),
    ("policy_payment_schedule", "api", "json")
]

# COMMAND ----------

config_data = []

for name, source, file_format in datasets:

    config_data.append((
        name,
        source.upper(),
        f"{base_path}/{source}/{name}/{name}.{file_format}",
        file_format,
        f"insurance_dev.bronze.{name}_raw",
        "FULL",
        True
    ))

# COMMAND ----------

config_df = spark.createDataFrame(
    config_data,
    [
        "dataset_name",
        "source_system",
        "source_path",
        "file_format",
        "target_table",
        "load_type",
        "is_active"
    ]
)

config_df.createOrReplaceTempView("source_config_input")

# COMMAND ----------

# MAGIC %md
# MAGIC Insert configurations using MERGE.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO insurance_dev.operations.source_config AS t
# MAGIC USING source_config_input AS s
# MAGIC ON t.dataset_name = s.dataset_name
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9.3 – Verify configuration table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT dataset_name,
# MAGIC        source_system,
# MAGIC        file_format,
# MAGIC        load_type,
# MAGIC        is_active
# MAGIC FROM insurance_dev.operations.source_config;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9.4 – Create reusable source reading function

# COMMAND ----------

def read_source(source_path, file_format):

    if file_format == "csv":

        return (
            spark.read
            .format("csv")
            .option("header", True)
            .option("inferSchema", False)
            .option("mode", "FAILFAST")
            .load(source_path)
        )

    elif file_format == "json":

        return (
            spark.read
            .format("json")
            .option("multiLine", True)
            .option("mode", "FAILFAST")
            .load(source_path)
        )

    else:

        raise ValueError(
            f"Unsupported format: {file_format}"
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9.5 – Create reusable metadata function

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    lit,
    current_timestamp,
    current_date
)

import uuid

# COMMAND ----------

def add_metadata(df, source_system, load_type, batch_id):

    return (
        df

        .withColumn(
            "_source_system",
            lit(source_system)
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
            lit(load_type)
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9.6 – Create reusable Delta writing function

# COMMAND ----------

def write_bronze(df, target_table):

    if spark.catalog.tableExists(target_table):

        raise RuntimeError(
            f"Target already exists: {target_table}"
        )

    (
        df.write
        .format("delta")
        .mode("append")
        .saveAsTable(target_table)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9.7 – Create ingestion audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.ingestion_audit
# MAGIC (
# MAGIC     batch_id STRING,
# MAGIC     dataset_name STRING,
# MAGIC     source_count BIGINT,
# MAGIC     target_count BIGINT,
# MAGIC     status STRING,
# MAGIC     error_message STRING,
# MAGIC     start_time TIMESTAMP,
# MAGIC     end_time TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9.8 – Read active configurations

# COMMAND ----------

active_configs = (
    spark.table(
        "insurance_dev.operations.source_config"
    )
    .filter(
        (col("is_active") == True) &
        (col("load_type") == "FULL")
    )
    .collect()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9.9 – Execute dynamic ingestion

# COMMAND ----------

from datetime import datetime, timezone
import uuid

batch_id = str(uuid.uuid4())

audit_table = "insurance_dev.operations.ingestion_audit"

audit_schema = spark.table(audit_table).schema

failed_datasets = []

# COMMAND ----------

for config in active_configs:

    start_time = datetime.now(timezone.utc)

    source_count = None
    target_count = None
    status = "FAILED"
    error_message = None

    try:

        # Read source data
        source_df = read_source(
            config.source_path,
            config.file_format
        )

        source_count = source_df.count()

        # Prevent accidental duplicate full load
        if spark.catalog.tableExists(config.target_table):

            target_count = spark.table(
                config.target_table
            ).count()

            status = "SKIPPED"

            error_message = "Target already exists; verify before reloading"

        else:

            # Add ingestion metadata
            bronze_df = add_metadata(
                source_df,
                config.source_system,
                config.load_type,
                batch_id
            )

            # Write Bronze Delta table
            write_bronze(
                bronze_df,
                config.target_table
            )

            # Validate target count
            target_count = spark.table(
                config.target_table
            ).count()

            if source_count != target_count:

                raise RuntimeError(
                    "Source and target count mismatch"
                )

            status = "SUCCESS"

    except Exception as e:

        status = "FAILED"
        error_message = str(e)

        failed_datasets.append(
            config.dataset_name
        )

    finally:

        end_time = datetime.now(timezone.utc)

        audit_record = [(
            batch_id,
            config.dataset_name,
            source_count,
            target_count,
            status,
            error_message,
            start_time,
            end_time
        )]

        audit_df = spark.createDataFrame(
            audit_record,
            schema=audit_schema
        )

        (
            audit_df.write
            .format("delta")
            .mode("append")
            .saveAsTable(audit_table)
        )

        print(config.dataset_name, status)

# COMMAND ----------

# MAGIC %md
# MAGIC After processing all datasets:

# COMMAND ----------

if failed_datasets:

    raise RuntimeError(
        f"Failed datasets: {failed_datasets}"
    )

else:

    print("Bronze ingestion loop completed")

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Verify Bronze tables

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN insurance_dev.bronze;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9.10 – Verify ingestion audit

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM insurance_dev.operations.ingestion_audit
# MAGIC ORDER BY start_time DESC;

# COMMAND ----------

display(
    spark.table(audit_table)
    .filter(col("batch_id") == batch_id)
    .select(
        "dataset_name",
        "source_count",
        "target_count",
        "status",
        "error_message"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9.11 – Verify latest batch status

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN insurance_dev.bronze;