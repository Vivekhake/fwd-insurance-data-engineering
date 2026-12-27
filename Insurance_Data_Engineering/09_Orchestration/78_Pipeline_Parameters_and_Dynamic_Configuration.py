# Databricks notebook source
# Step 1: Create widgets

dbutils.widgets.text("environment", "dev")
dbutils.widgets.text("catalog_name", "insurance_dev")
dbutils.widgets.text(
    "source_table",
    "premium_details_raw"
)
dbutils.widgets.text(
    "load_type",
    "incremental"
)
dbutils.widgets.text(
    "processing_date",
    "2026-12-25"
)

# Step 2: Read parameters

environment = dbutils.widgets.get("environment")
catalog_name = dbutils.widgets.get("catalog_name")
source_table = dbutils.widgets.get("source_table")
load_type = dbutils.widgets.get("load_type")
processing_date = dbutils.widgets.get("processing_date")

# Step 3: Display configuration

print("Environment:", environment)
print("Catalog:", catalog_name)
print("Source table:", source_table)
print("Load type:", load_type)
print("Processing date:", processing_date)

# COMMAND ----------

# MAGIC %md
# MAGIC Why use widgets?
# MAGIC
# MAGIC Widgets allow us to receive parameter values from the notebook interface or a Lakeflow Job.
# MAGIC
# MAGIC For example, the same code can receive:

# COMMAND ----------

# MAGIC %md
# MAGIC environment = dev
# MAGIC
# MAGIC catalog_name = insurance_dev

# COMMAND ----------

# MAGIC %md
# MAGIC environment = dev
# MAGIC
# MAGIC catalog_name = insurance_dev

# COMMAND ----------

# MAGIC %md
# MAGIC or:
# MAGIC
# MAGIC environment = prod
# MAGIC
# MAGIC catalog_name = insurance_prod

# COMMAND ----------

# MAGIC %md
# MAGIC The notebook does not need separate versions for each environment.
# MAGIC
# MAGIC Illustrative output:

# COMMAND ----------

# MAGIC %md
# MAGIC Environment: dev
# MAGIC
# MAGIC Catalog: insurance_dev
# MAGIC
# MAGIC Source table: premium_details_raw
# MAGIC
# MAGIC Load type: incremental
# MAGIC
# MAGIC Processing date: 2026-12-25

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Add parameter validation
# MAGIC
# MAGIC Add this section after reading the widgets:

# COMMAND ----------

from datetime import datetime

# Allowed environments
allowed_environments = ["dev", "test", "prod"]

if environment not in allowed_environments:
    raise ValueError(
        f"Invalid environment: {environment}"
    )

# Validate catalog mapping
expected_catalogs = {
    "dev": "insurance_dev",
    "test": "insurance_test",
    "prod": "insurance_prod"
}

if catalog_name != expected_catalogs[environment]:
    raise ValueError(
        "Environment and catalog do not match"
    )

# Validate load type
allowed_load_types = ["full", "incremental"]

if load_type not in allowed_load_types:
    raise ValueError(
        f"Invalid load type: {load_type}"
    )

# Validate source table
allowed_sources = ["premium_details_raw"]

if source_table not in allowed_sources:
    raise ValueError(
        f"Unsupported source table: {source_table}"
    )

# Validate processing date
try:
    datetime.strptime(processing_date, "%Y-%m-%d")
except ValueError:
    raise ValueError(
        "Processing date must be YYYY-MM-DD"
    )

print("Configuration validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Expected output:
# MAGIC
# MAGIC Environment: dev
# MAGIC
# MAGIC Catalog: insurance_dev
# MAGIC
# MAGIC Configuration validation successful

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Build a dynamic source table reference

# COMMAND ----------

"insurance_dev.bronze.premium_details_raw"

# COMMAND ----------

# MAGIC %md
# MAGIC Instead, construct the source from validated configuration.

# COMMAND ----------

source_full_name = (
    f"{catalog_name}.bronze.{source_table}"
)

print("Dynamic source:", source_full_name)

if not spark.catalog.tableExists(source_full_name):
    raise Exception(
        f"Source table does not exist: {source_full_name}"
    )

source_df = spark.read.table(source_full_name)

print("Source record count:", source_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Illustrative output:

# COMMAND ----------

# MAGIC %md
# MAGIC Dynamic source: insurance_dev.bronze.premium_details_raw
# MAGIC
# MAGIC Source record count: 962

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Dynamic target table configuration
# MAGIC
# MAGIC Environment	Target
# MAGIC
# MAGIC dev	insurance_dev.operations.fwd_premium_dynamic_demo
# MAGIC
# MAGIC test	insurance_test.operations.fwd_premium_dynamic_demo
# MAGIC
# MAGIC prod	insurance_prod.operations.fwd_premium_dynamic_demo

# COMMAND ----------

target_schema = "operations"
target_table = "fwd_premium_dynamic_demo"

target_full_name = (
    f"{catalog_name}.{target_schema}.{target_table}"
)

print("Dynamic target:", target_full_name)

# COMMAND ----------

# MAGIC %md
# MAGIC For this practice, we can write a sample output using:

# COMMAND ----------

(
    source_df
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(target_full_name)
)

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Configure the Step 77 Lakeflow Job

# COMMAND ----------

# MAGIC %md
# MAGIC 8.1 Add job-level parameters

# COMMAND ----------

# MAGIC %md
# MAGIC 8.2 Configure the notebook task

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Important – pass parameters into the Step 75 pipeline

# COMMAND ----------

# MAGIC %md
# MAGIC 9.1 If using SQL pipeline source
# MAGIC
# MAGIC For example, a SQL pipeline can use:

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REFRESH MATERIALIZED VIEW premium_source_demo
# MAGIC AS
# MAGIC SELECT *
# MAGIC FROM IDENTIFIER(
# MAGIC     :catalog_name || '.bronze.premium_details_raw'
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC 9.2 If using Python pipeline source
# MAGIC
# MAGIC 1. Open your Step 75 pipeline.
# MAGIC
# MAGIC 2. Select Settings.
# MAGIC
# MAGIC 3. Find Configuration.
# MAGIC
# MAGIC 4. Add the following example keys and values:
# MAGIC
# MAGIC Configuration key	Example value
# MAGIC
# MAGIC fwd.catalog_name	insurance_dev
# MAGIC
# MAGIC fwd.source_schema	bronze
# MAGIC
# MAGIC fwd.source_table	premium_details_raw
# MAGIC
# MAGIC Then read them inside the Python pipeline source:

# COMMAND ----------

dbutils.widgets.text("source_schema", "bronze")

# COMMAND ----------


# Step 1: Create missing parameter if required
if "source_schema" not in dbutils.widgets.getAll():
    dbutils.widgets.text("source_schema", "bronze")


# Step 2: Read existing notebook parameters
catalog_name = dbutils.widgets.get("catalog_name")
source_schema = dbutils.widgets.get("source_schema")
source_table = dbutils.widgets.get("source_table")


# Step 3: Generate dynamic source table name
source_full_name = (
    f"{catalog_name}.{source_schema}.{source_table}"
)


# Step 4: Print configuration
print("Catalog Name  :", catalog_name)
print("Source Schema :", source_schema)
print("Source Table  :", source_table)
print("Full Table    :", source_full_name)


# Step 5: Read source table
source_df = spark.read.table(source_full_name)


# Step 6: Validate record count
print("Source Count  :", source_df.count())


# Step 7: Display source data
display(source_df)


# COMMAND ----------

# MAGIC %md
# MAGIC 10. Task values – pass dynamic output information

# COMMAND ----------

source_count = source_df.count()

dbutils.jobs.taskValues.set(
    key="source_record_count",
    value=source_count
)

dbutils.jobs.taskValues.set(
    key="source_table_name",
    value=source_full_name
)

# COMMAND ----------

# MAGIC %md
# MAGIC Now configure a downstream notebook task with these parameters:
# MAGIC
# MAGIC Key	Value
# MAGIC
# MAGIC source_record_count	
# MAGIC
# MAGIC {{tasks.source_check.values.source_record_count}}
# MAGIC
# MAGIC source_table_name
# MAGIC
# MAGIC {{tasks.source_check.values.source_table_name}}
# MAGIC
# MAGIC In the downstream notebook:

# COMMAND ----------

dbutils.widgets.text("source_record_count", "0")
dbutils.widgets.text("source_table_name", "")

source_record_count = int(
    dbutils.widgets.get("source_record_count")
)

source_table_name = dbutils.widgets.get(
    "source_table_name"
)

print("Source count:", source_record_count)
print("Source table:", source_table_name)

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Advanced – environment-based configuration

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Advanced – dynamic processing 
# MAGIC
# MAGIC Instead of manually entering the date every time, set the job parameter default to:

# COMMAND ----------

'{{job.start_time.iso_date}}'

# COMMAND ----------

processing_date = 2026-12-20

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Validate the configuration

# COMMAND ----------

print("Environment:", environment)
print("Catalog:", catalog_name)
print("Source:", source_full_name)
print("Target:", target_full_name)
print("Load type:", load_type)
print("Processing date:", processing_date)

# COMMAND ----------

# MAGIC %md
# MAGIC Validation 2 – Check source table

# COMMAND ----------

if not spark.catalog.tableExists(source_full_name):
    raise Exception("Source table not found")

print("Source table validation passed")

# COMMAND ----------

# MAGIC %md
# MAGIC Validation 3 – Check the target
# MAGIC
# MAGIC After writing the practice target:

# COMMAND ----------

if not spark.catalog.tableExists(target_full_name):
    raise Exception("Target table not found")

print("Target table validation passed")

# COMMAND ----------

# MAGIC %md
# MAGIC Validation 4 – Verify the output

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.operations.fwd_premium_dynamic_demo
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %md
# MAGIC 14. Important production considerations
# MAGIC
# MAGIC A. Avoid accidental full refreshes

# COMMAND ----------

# %sql
# WHERE payment_date >= :start_date
#   AND payment_date < :end_date

# COMMAND ----------

# %sql
# WHERE payment_date >= :start_date

# COMMAND ----------

# MAGIC %md
# MAGIC . Avoid overwriting production tables
# MAGIC
# MAGIC - Use dedicated development demo tables for overwrite testing.
# MAGIC
# MAGIC - Use approved MERGE logic for incremental production updates.
# MAGIC
# MAGIC - Validate environment and catalog mapping.
# MAGIC
# MAGIC - Restrict production permissions.
# MAGIC
# MAGIC - Keep secrets and credentials out of notebook parameters.

# COMMAND ----------

# MAGIC %md
# MAGIC C. Pipeline concurrency