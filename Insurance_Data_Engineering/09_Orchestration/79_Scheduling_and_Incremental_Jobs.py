# Databricks notebook source
# MAGIC %md
# MAGIC 4. Configure the daily job in Databricks

# COMMAND ----------

# MAGIC %md
# MAGIC We will use the practice job name:
# MAGIC
# MAGIC fwd_insurance_daily_workflow_demo
# MAGIC
# MAGIC Follow these steps in your workspace:
# MAGIC
# MAGIC 1. Open Jobs & Pipelines.
# MAGIC
# MAGIC 2. Open the existing Step 77 practice job if you want to extend that workflow, or create a separate practice job.
# MAGIC
# MAGIC 3. Add a notebook task pointing to the Step 79 notebook.
# MAGIC
# MAGIC 4. Set the job name to fwd_insurance_daily_workflow_demo.
# MAGIC
# MAGIC 5. Under Schedules & Triggers, choose Add trigger.
# MAGIC
# MAGIC 6. Select Scheduled.
# MAGIC
# MAGIC 7. Select Advanced schedule settings.
# MAGIC
# MAGIC 8. Set the time to 2:00 AM.
# MAGIC
# MAGIC 9. Select timezone Asia/Kolkata.
# MAGIC
# MAGIC 10. Save the schedule.

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Incremental processing – the important concept
# MAGIC
# MAGIC Watermark meaning
# MAGIC
# MAGIC 6. Create the practice watermark and target tables

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.fwd_payment_watermark_demo
# MAGIC (
# MAGIC     pipeline_name STRING,
# MAGIC     last_ingestion_timestamp TIMESTAMP,
# MAGIC     updated_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Initialize the watermark only if it does not already have a row:

# COMMAND ----------

# MAGIC
# MAGIC %sql
# MAGIC MERGE INTO
# MAGIC insurance_dev.operations.fwd_payment_watermark_demo AS target
# MAGIC USING (
# MAGIC     SELECT
# MAGIC         'fwd_premium_incremental_demo' AS pipeline_name,
# MAGIC         TIMESTAMP('1970-01-01 00:00:00')
# MAGIC             AS last_ingestion_timestamp,
# MAGIC         current_timestamp() AS updated_at
# MAGIC ) AS source
# MAGIC ON target.pipeline_name = source.pipeline_name
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT (
# MAGIC     pipeline_name,
# MAGIC     last_ingestion_timestamp,
# MAGIC     updated_at
# MAGIC )
# MAGIC VALUES (
# MAGIC     source.pipeline_name,
# MAGIC     source.last_ingestion_timestamp,
# MAGIC     source.updated_at
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC Create an empty target with the required Bronze columns:

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.fwd_payment_incremental_demo
# MAGIC USING DELTA
# MAGIC AS
# MAGIC SELECT
# MAGIC     payment_id,
# MAGIC     policy_id,
# MAGIC     schedule_id,
# MAGIC     amount,
# MAGIC     currency,
# MAGIC     payment_date,
# MAGIC     updated_at,
# MAGIC     _source_system,
# MAGIC     _source_file,
# MAGIC     _ingestion_timestamp,
# MAGIC     _ingestion_date,
# MAGIC     _batch_id,
# MAGIC     _load_type
# MAGIC FROM insurance_dev.bronze.premium_details_raw
# MAGIC WHERE 1 = 0;

# COMMAND ----------

# MAGIC %md
# MAGIC Check the tables:

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.operations.fwd_payment_watermark_demo;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.operations.fwd_payment_incremental_demo;

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Complete PySpark incremental processing implementation

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7.1 – Read the previous watermark

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable
from datetime import timedelta

WATERMARK_TABLE = (
    "insurance_dev.operations.fwd_payment_watermark_demo"
)

TARGET_TABLE = (
    "insurance_dev.operations.fwd_payment_incremental_demo"
)

SOURCE_TABLE = "insurance_dev.bronze.premium_details_raw"

PIPELINE_NAME = "fwd_premium_incremental_demo"

LOOKBACK_HOURS = 24

watermark_row = (
    spark.table(WATERMARK_TABLE)
    .filter(F.col("pipeline_name") == PIPELINE_NAME)
    .select("last_ingestion_timestamp")
    .first()
)

if watermark_row is None:
    raise ValueError("Watermark record not found.")

previous_watermark = watermark_row[
    "last_ingestion_timestamp"
]

print("Previous watermark:", previous_watermark)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7.2 – Read only the recent incremental records

# COMMAND ----------

from datetime import timedelta

lookback_start = (
    previous_watermark - timedelta(hours=LOOKBACK_HOURS)
)

source_df = (
    spark.table(SOURCE_TABLE)
    .filter(
        F.col("_ingestion_timestamp").isNotNull()
    )
    .filter(
        F.col("_ingestion_timestamp") >= F.lit(lookback_start)
    )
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
)

print("Lookback start:", lookback_start)
print("Incremental records:", source_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7.3 – Validate the merge key

# COMMAND ----------

# Collapse exact duplicate rows (same record ingested twice
# in the same batch) so only genuine key conflicts raise below.
source_df = source_df.distinct()

null_key_count = (
    source_df
    .filter(F.col("payment_id").isNull())
    .count()
)

duplicate_key_count = (
    source_df
    .groupBy("payment_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

if null_key_count > 0:
    raise ValueError(
        f"Found {null_key_count} records with null payment_id."
    )

if duplicate_key_count > 0:
    raise ValueError(
        f"Found {duplicate_key_count} duplicate payment_id groups. "
        "Confirm the source key/version logic before merging."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7.4 – Calculate the next watermark

# COMMAND ----------

max_row = source_df.agg(
    F.max("_ingestion_timestamp").alias("max_timestamp")
).first()

new_watermark = max_row["max_timestamp"]

print("New watermark candidate:", new_watermark)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7.5 – Merge records into the target

# COMMAND ----------

record_count = source_df.count()

if record_count > 0:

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
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    print("Target MERGE completed.")
    print("Records read:", record_count)

else:
    print("No new records found. Target was not changed.")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7.6 – Advance the watermark only after MERGE succeeds

# COMMAND ----------

if record_count > 0 and new_watermark is not None:

    watermark_delta = DeltaTable.forName(
        spark,
        WATERMARK_TABLE
    )

    watermark_delta.update(
        condition=(
            F.col("pipeline_name") == PIPELINE_NAME
        ),
        set={
            "last_ingestion_timestamp": F.lit(new_watermark),
            "updated_at": F.current_timestamp()
        }
    )

    print("Watermark updated:", new_watermark)

else:
    print("Watermark unchanged.")

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Prevent overlapping job runs
# MAGIC
# MAGIC Configure these settings
# MAGIC
# MAGIC 1. Open your job.
# MAGIC
# MAGIC 2. Go to Advanced settings.
# MAGIC
# MAGIC 3. Set Maximum concurrent runs to 1.
# MAGIC
# MAGIC 4. Enable Queue.
# MAGIC
# MAGIC 5. Save the job.

# COMMAND ----------

merge_builder = (
    DeltaTable.forName(spark, TARGET_TABLE)
    .alias("target")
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
)

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Backfill scheduling – process an older business date

# COMMAND ----------

dbutils.widgets.text(
    "processing_date",
    "2026-12-20"
)

processing_date = dbutils.widgets.get(
    "processing_date"
)

print("Backfill business date:", processing_date)

# COMMAND ----------

# MAGIC %md
# MAGIC Filter by the business payment date:

# COMMAND ----------

backfill_df = (
    spark.table(
        "insurance_dev.bronze.premium_details_raw"
    )
    .filter(
        F.try_to_date("payment_date")
        == F.to_date(F.lit(processing_date))
    )
)

display(backfill_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Validation queries
# MAGIC
# MAGIC Check total processed records

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_processed_records
# MAGIC FROM insurance_dev.operations.fwd_payment_incremental_demo;

# COMMAND ----------

# MAGIC %md
# MAGIC Check duplicate payment IDs

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     payment_id,
# MAGIC     COUNT(*) AS record_count
# MAGIC FROM insurance_dev.operations.fwd_payment_incremental_demo
# MAGIC GROUP BY payment_id
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# MAGIC %md
# MAGIC Expected: zero rows, assuming payment_id is confirmed as the unique target key.
# MAGIC
# MAGIC Check the watermark

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     pipeline_name,
# MAGIC     last_ingestion_timestamp,
# MAGIC     updated_at
# MAGIC FROM insurance_dev.operations.fwd_payment_watermark_demo
# MAGIC WHERE pipeline_name = 'fwd_premium_incremental_demo';

# COMMAND ----------

# MAGIC %md
# MAGIC Check records by ingestion date

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     _ingestion_date,
# MAGIC     COUNT(*) AS payment_count,
# MAGIC     SUM(amount) AS total_amount
# MAGIC FROM insurance_dev.operations.fwd_payment_incremental_demo
# MAGIC GROUP BY _ingestion_date
# MAGIC ORDER BY _ingestion_date;