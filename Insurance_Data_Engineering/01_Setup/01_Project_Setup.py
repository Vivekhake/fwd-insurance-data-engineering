# Databricks notebook source
# MAGIC
# MAGIC %sqlt
# MAGIC
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE CATALOG IF NOT EXISTS insurance_dev
# MAGIC COMMENT 'Insurance Data Engineering Project - Development';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE CATALOG EXTENDED insurance_dev;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC USE CATALOG insurance_dev;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT current_catalog();

# COMMAND ----------

# MAGIC %md
# MAGIC Before processing source data, we need a location to receive and preserve original files.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS insurance_dev.landing
# MAGIC COMMENT 'Original insurance source files';

# COMMAND ----------

# MAGIC %md
# MAGIC To store source data with minimal transformation, along with ingestion metadata.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS insurance_dev.bronze
# MAGIC COMMENT 'Raw insurance Delta tables';

# COMMAND ----------

# MAGIC %md
# MAGIC Source data may contain duplicates, NULL values, invalid dates, incorrect amounts and invalid customer references.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS insurance_dev.silver
# MAGIC COMMENT 'Cleaned and validated insurance data';

# COMMAND ----------

# MAGIC %md
# MAGIC Business users need meaningful and analysis-ready data instead of individual raw records.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS insurance_dev.gold
# MAGIC COMMENT 'Insurance dimensional model and business KPIs';

# COMMAND ----------

# MAGIC %md
# MAGIC Different business departments require different information.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS insurance_dev.mart
# MAGIC COMMENT 'Department-specific insurance analytics';

# COMMAND ----------

# MAGIC %md
# MAGIC We should not silently delete invalid records during data processing.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS insurance_dev.quarantine
# MAGIC COMMENT 'Rejected records and data quality failures';

# COMMAND ----------

# MAGIC %md
# MAGIC In production projects, processing data is not sufficient. We also need to track whether pipelines are running correctly.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS insurance_dev.operations
# MAGIC COMMENT 'Pipeline monitoring, audit and recovery';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW SCHEMAS IN insurance_dev;

# COMMAND ----------

# MAGIC %md
# MAGIC To verify the schema owner, description and other available metadata.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE SCHEMA EXTENDED insurance_dev.bronze;

# COMMAND ----------

# MAGIC %md
# MAGIC To store the original files required for our initial full-load pipeline.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE VOLUME IF NOT EXISTS
# MAGIC insurance_dev.landing.source_files
# MAGIC COMMENT 'Initial insurance source files';

# COMMAND ----------

# MAGIC %md
# MAGIC To separate newly arriving data from initial historical source files.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE VOLUME IF NOT EXISTS
# MAGIC insurance_dev.landing.incoming_files
# MAGIC COMMENT 'Incremental and streaming source files';

# COMMAND ----------

# MAGIC %md
# MAGIC To track streaming processing progress and support recovery after pipeline failures.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE VOLUME IF NOT EXISTS
# MAGIC insurance_dev.operations.checkpoints
# MAGIC COMMENT 'Streaming and Auto Loader checkpoints';

# COMMAND ----------

# MAGIC %md
# MAGIC Auto Loader can use this location to store inferred schema information and track schema evolution.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE VOLUME IF NOT EXISTS
# MAGIC insurance_dev.operations.schema_tracking
# MAGIC COMMENT 'Auto Loader schema tracking';

# COMMAND ----------

# MAGIC %md
# MAGIC Expected Volume names:

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW VOLUMES IN insurance_dev.landing;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW VOLUMES IN insurance_dev.operations;

# COMMAND ----------

# MAGIC %md
# MAGIC Instead of writing the complete path repeatedly, we define reusable variables.

# COMMAND ----------

source_path = "/Volumes/insurance_dev/landing/source_files"

incoming_path = "/Volumes/insurance_dev/landing/incoming_files"

# COMMAND ----------

# MAGIC %md
# MAGIC Instead of writing five separate directory creation commands, we use a loop to automate repetitive operations.

# COMMAND ----------

database_tables = [
    "customer",
    "policy",
    "insurance_product",
    "agent",
    "claims"
]

for table in database_tables:
    dbutils.fs.mkdirs(
        f"{source_path}/database/{table}"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Although both use CSV format, their original source systems and ingestion requirements are different.

# COMMAND ----------

csv_tables = [
    "campaign",
    "campaign_customer",
    "telecaller",
    "telecaller_activity"
]

for table in csv_tables:
    dbutils.fs.mkdirs(
        f"{source_path}/csv/{table}"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Different API endpoints may return different JSON structures.

# COMMAND ----------

api_tables = [
    "premium_details",
    "policy_payment_schedule"
]

for table in api_tables:
    dbutils.fs.mkdirs(
        f"{source_path}/api/{table}"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Create incremental and streaming directories

# COMMAND ----------

dbutils.fs.mkdirs(
    f"{incoming_path}/incremental/customer"
)

dbutils.fs.mkdirs(
    f"{incoming_path}/streaming/payment"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 5.6 – Verify directory creation

# COMMAND ----------

display(dbutils.fs.ls(source_path))

# COMMAND ----------

# MAGIC %md
# MAGIC Verify database directories

# COMMAND ----------

display(
    dbutils.fs.ls(f"{source_path}/database")
)

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Verify all uploaded files

# COMMAND ----------

def list_all_files(path):

    for item in dbutils.fs.ls(path):

        if item.isDir():
            list_all_files(item.path)

        else:
            print(item.path)

# COMMAND ----------

list_all_files(source_path)
list_all_files(incoming_path)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate total file count

# COMMAND ----------

def count_files(path):

    total = 0

    for item in dbutils.fs.ls(path):

        if item.isDir():
            total += count_files(item.path)

        else:
            total += 1

    return total

# COMMAND ----------

initial_count = count_files(source_path)

incoming_count = count_files(incoming_path)

print("Initial source files:", initial_count)
print("Incoming files:", incoming_count)
print("Total files:", initial_count + incoming_count)