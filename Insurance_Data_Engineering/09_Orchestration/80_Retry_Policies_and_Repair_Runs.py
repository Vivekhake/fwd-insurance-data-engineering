# Databricks notebook source
# MAGIC %md
# MAGIC 2. Retry vs Repair Run

# COMMAND ----------

# MAGIC %md
# MAGIC 3. Configure retry policies in the UI
# MAGIC
# MAGIC Setting	Example value
# MAGIC
# MAGIC Maximum retries	2
# MAGIC
# MAGIC Minimum retry interval	2 minutes
# MAGIC
# MAGIC Retry on timeout	Enable only if appropriate
# MAGIC
# MAGIC Task timeout	60 minutes (example)

# COMMAND ----------

# MAGIC %md
# MAGIC Configuration steps
# MAGIC
# MAGIC 1. Open Jobs & Pipelines.
# MAGIC
# MAGIC 2. Open fwd_insurance_step80_recovery_demo.
# MAGIC
# MAGIC 3. Select the premium MERGE task.
# MAGIC
# MAGIC 4. Open Advanced settings.
# MAGIC
# MAGIC 5. Find Retries and click Add.
# MAGIC
# MAGIC 6. Set maximum retries to 2.
# MAGIC
# MAGIC 7. Set the retry interval to 2 minutes.
# MAGIC
# MAGIC 8. Review the timeout setting.
# MAGIC
# MAGIC 9. Save the task.

# COMMAND ----------

# MAGIC %md
# MAGIC Incorrect approach – append on every retry

# COMMAND ----------

# source_df.write \
#     .format("delta") \
#     .mode("append") \
#     .saveAsTable(
#         "insurance_dev.operations.fwd_payment_incremental_demo"
#     )

# COMMAND ----------

# MAGIC %md
# MAGIC Better approach – use Delta MERGE

# COMMAND ----------

from delta.tables import DeltaTable

SOURCE_TABLE = "insurance_dev.bronze.premium_details_raw"

source_df = (
    spark.table(SOURCE_TABLE)
    .select(
        "payment_id",
        "policy_id",
        "schedule_id",
        "amount",
        "currency",
        "payment_date",
        "updated_at",
        "_source_system",
        "_source_file",
        "_ingestion_timestamp",
        "_ingestion_date",
        "_batch_id",
        "_load_type"
    )
    .distinct()
)

TARGET_TABLE = (
    "insurance_dev.operations.fwd_payment_incremental_demo"
)

target_delta = DeltaTable.forName(
    spark,
    TARGET_TABLE
)

(
    target_delta.alias("target")
    .merge(
        source_df.alias("source"),
        "target.payment_id = source.payment_id"
    )
    .whenMatchedUpdateAll(
        condition="""
            source._ingestion_timestamp
            >= target._ingestion_timestamp
        """
    )
    .whenNotMatchedInsertAll()
    .execute()
)

print("Idempotent MERGE completed.")

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Implement controlled failure handling in the notebook
# MAGIC
# MAGIC Create this example in your Step 80 notebook:

# COMMAND ----------

from pyspark.sql import functions as F

def validate_incremental_target():

    target_table = (
        "insurance_dev.operations.fwd_payment_incremental_demo"
    )

    target_df = spark.table(target_table)

    total_count = target_df.count()

    null_payment_ids = (
        target_df
        .filter(F.col("payment_id").isNull())
        .count()
    )

    if null_payment_ids > 0:
        raise ValueError(
            f"Found {null_payment_ids} null payment IDs."
        )

    print("Target validation passed.")
    print("Total records:", total_count)

    return total_count


try:

    processed_count = validate_incremental_target()

    print("Step 80 validation completed.")

except Exception as error:

    print("Task failed:", str(error))

    # Re-raise so Lakeflow Jobs sees the failure.
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Add an audit log for recovery

# COMMAND ----------

# MAGIC %md
# MAGIC Create a practice audit table:

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.fwd_step80_recovery_audit
# MAGIC (
# MAGIC     pipeline_name STRING,
# MAGIC     task_name STRING,
# MAGIC     execution_status STRING,
# MAGIC     error_message STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Write an audit record after a successful validation:

# COMMAND ----------

audit_data = [(
    "fwd_insurance_step80_recovery_demo",
    "premium_target_validation",
    "SUCCESS",
    None
)]

audit_df = spark.createDataFrame(
    audit_data,
    """
        pipeline_name STRING,
        task_name STRING,
        execution_status STRING,
        error_message STRING
    """
).withColumn(
    "execution_timestamp",
    F.current_timestamp()
)

audit_df.write \
    .format("delta") \
    .mode("append") \
    .saveAsTable(
        "insurance_dev.operations.fwd_step80_recovery_audit"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Check the audit records:

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.operations.fwd_step80_recovery_audit
# MAGIC ORDER BY execution_timestamp DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Repair a failed job run
# MAGIC
# MAGIC Task	First run status
# MAGIC
# MAGIC source_check	Succeeded
# MAGIC
# MAGIC incremental_processing	Succeeded
# MAGIC
# MAGIC premium_merge	Failed
# MAGIC
# MAGIC gold_validation	Skipped
# MAGIC
# MAGIC After identifying and correcting the cause, repair the original run.
# MAGIC
# MAGIC Step-by-step UI implementation
# MAGIC
# MAGIC 1. Open Jobs & Pipelines.
# MAGIC
# MAGIC 2. Select fwd_insurance_step80_recovery_demo.
# MAGIC
# MAGIC 3. Open the Runs tab.
# MAGIC
# MAGIC 4. Select the failed run.
# MAGIC
# MAGIC 5. Open its run details or task matrix.
# MAGIC
# MAGIC 6. Select Repair run.
# MAGIC
# MAGIC 7. Review which tasks will be rerun.
# MAGIC
# MAGIC 8. Select the failed task and its dependent task, if not already 
# MAGIC included.
# MAGIC
# MAGIC 9. Confirm the parameters.
# MAGIC
# MAGIC 10. Click Repair run.

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Configure failure dependencies in the job

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Failure scenarios – practical recovery decisions

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Advanced: understand retry configuration through the Jobs API
# MAGIC
# MAGIC For interviews, you should recognize these retry-related fields:

# COMMAND ----------

# %sql
# {
#   "max_retries": 2,
#   "min_retry_interval_millis": 120000,
#   "retry_on_timeout": true
# }

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Validation after recovery
# MAGIC
# MAGIC A. Check duplicate payment IDs

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     payment_id,
# MAGIC     COUNT(*) AS total_count
# MAGIC FROM insurance_dev.operations.fwd_payment_incremental_demo
# MAGIC GROUP BY payment_id
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# MAGIC %md
# MAGIC B. Check the audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     pipeline_name,
# MAGIC     task_name,
# MAGIC     execution_status,
# MAGIC     execution_timestamp
# MAGIC FROM insurance_dev.operations.fwd_step80_recovery_audit
# MAGIC ORDER BY execution_timestamp DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC C. Check watermark

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.operations.fwd_payment_watermark_demo
# MAGIC WHERE pipeline_name = 'fwd_premium_incremental_demo';

# COMMAND ----------

# MAGIC %md
# MAGIC D. Check final Gold validation