# Databricks notebook source
# MAGIC %md
# MAGIC 4. Prepare the notebook – source check

# COMMAND ----------

from pyspark.sql import functions as F

source_table = "insurance_dev.bronze.premium_details_raw"

# Check that the source table exists
if not spark.catalog.tableExists(source_table):
    raise Exception(f"Source table not found: {source_table}")

# Read Bronze data
bronze_df = spark.read.table(source_table)

# Count source records
source_count = bronze_df.count()

print("Source table:", source_table)
print("Source records:", source_count)

# Stop the workflow if there is no source data
if source_count == 0:
    raise Exception("Bronze source table is empty")

# Pass source count to the next task
dbutils.jobs.taskValues.set(
    key="source_record_count",
    value=source_count
)

dbutils.jobs.taskValues.set(
    key="source_ready",
    value=True
)

print("Source validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Add job parameters

# COMMAND ----------

dbutils.widgets.text("environment", "dev")
dbutils.widgets.text("catalog_name", "insurance_dev")
dbutils.widgets.text("processing_date", "2026-12-25")
dbutils.widgets.text("load_type", "incremental")

environment = dbutils.widgets.get("environment")
catalog_name = dbutils.widgets.get("catalog_name")
processing_date = dbutils.widgets.get("processing_date")
load_type = dbutils.widgets.get("load_type")

print("Environment:", environment)
print("Catalog:", catalog_name)
print("Processing date:", processing_date)
print("Load type:", load_type)

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Advanced – pass task values between notebooks

# COMMAND ----------

dbutils.jobs.taskValues.set(
    key="source_record_count",
    value=source_count
)

# COMMAND ----------

# MAGIC %md
# MAGIC In another downstream notebook, retrieve it using:

# COMMAND ----------

source_count = dbutils.jobs.taskValues.get(
    taskKey="source_check",
    key="source_record_count",
    debugValue=0
)

print("Records received from source check:", source_count)

# COMMAND ----------

# MAGIC %md
# MAGIC . Advanced – conditional task execution
# MAGIC Consider this FWD business requirement:
# MAGIC
# MAGIC - If the pipeline succeeds, run Gold validation.
# MAGIC
# MAGIC - If the pipeline fails, run an error investigation task.
# MAGIC
# MAGIC - Do not run Gold validation after a pipeline failure.

# COMMAND ----------

# MAGIC %md
# MAGIC Practical error-handling design

# COMMAND ----------

print("FWD pipeline failure investigation started")

print("Check the following:")
print("1. Pipeline update status")
print("2. Failed task details")
print("3. Source table availability")
print("4. Unity Catalog permissions")
print("5. Data quality expectation failures")

print("Investigation checklist completed")

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Configure failure notifications
# MAGIC
# MAGIC 10.1. Open fwd_insurance_step77_job_demo.
# MAGIC
# MAGIC 10.2. Open job details or notifications.
# MAGIC
# MAGIC 10.3. Add the appropriate team email address.
# MAGIC
# MAGIC 10.4. Select the failure notification event.
# MAGIC
# MAGIC 10.5. Save the configuration.

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Configure the production identity
# MAGIC
# MAGIC The service principal should have only the permissions required to:
# MAGIC
# MAGIC - Read the existing Bronze table.
# MAGIC
# MAGIC - Execute the pipeline.
# MAGIC
# MAGIC - Create or update the Silver and Gold outputs.
# MAGIC
# MAGIC - Run validation notebooks.
# MAGIC
# MAGIC - Access the required compute resources.

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Test the workflow with different scenarios

# COMMAND ----------

# MAGIC %md
# MAGIC How to run the job:
# MAGIC
# MAGIC 1. Open the job.
# MAGIC
# MAGIC 2. Select Run now.
# MAGIC
# MAGIC 3. Open the Runs tab.
# MAGIC
# MAGIC 4. Select the latest run.
# MAGIC
# MAGIC 5. Inspect the task graph.
# MAGIC
# MAGIC 6. Open each task to review logs and outputs.