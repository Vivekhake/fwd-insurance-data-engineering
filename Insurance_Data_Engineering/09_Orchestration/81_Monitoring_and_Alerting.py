# Databricks notebook source
# MAGIC %md
# MAGIC 2. Monitoring architecture

# COMMAND ----------

# MAGIC %md
# MAGIC Level 1 – Job Monitoring
# MAGIC
# MAGIC Job status, duration, task failures, retries and run history.
# MAGIC
# MAGIC Level 2 – Pipeline Monitoring
# MAGIC
# MAGIC Pipeline updates, table status, execution progress and streaming backlog.
# MAGIC
# MAGIC Level 3 – Data Quality Monitoring
# MAGIC
# MAGIC Null values, duplicate keys, rejected records and expectation failures.
# MAGIC
# MAGIC Level 4 – Business SLA Monitoring
# MAGIC
# MAGIC Data freshness, payment totals, completion deadline and business report availability.

# COMMAND ----------

# MAGIC %md
# MAGIC 3. Job monitoring through the Databricks UI
# MAGIC
# MAGIC First, understand how to monitor a job without writing code.
# MAGIC Practical UI steps
# MAGIC
# MAGIC 3.1. Open Jobs & Pipelines.
# MAGIC
# MAGIC 3.2. Select your FWD practice job.
# MAGIC
# MAGIC 3.3. Open the Runs tab.
# MAGIC
# MAGIC 3.4. Select a particular run.
# MAGIC
# MAGIC 3.5. Inspect its Graph, Timeline or List view.
# MAGIC
# MAGIC 3.6. Select a task to inspect its output, logs, duration and status.
# MAGIC
# MAGIC 3.7. Check whether the run had retries or repair attempts.

# COMMAND ----------

# MAGIC %md
# MAGIC 4. Configure job failure notifications
# MAGIC
# MAGIC UI configuration
# MAGIC
# MAGIC 1. Open your FWD job.
# MAGIC
# MAGIC 2. Go to Job details.
# MAGIC
# MAGIC 3. Find Job notifications.
# MAGIC
# MAGIC 4. Click Edit notifications.
# MAGIC
# MAGIC 5. Add a notification destination.
# MAGIC
# MAGIC 6. Select an email address or configured system destination.
# MAGIC
# MAGIC 7. Select the failure event.
# MAGIC
# MAGIC 8. Save.

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Pipeline event log monitoring

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM event_log('17587be6-97c1-4e64-bc56-b20b9ec38fbd')
# MAGIC ORDER BY timestamp DESC
# MAGIC LIMIT 100;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 5.1 – Monitor pipeline progress

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     timestamp,
# MAGIC     event_type,
# MAGIC     origin,
# MAGIC     message
# MAGIC FROM event_log('17587be6-97c1-4e64-bc56-b20b9ec38fbd')
# MAGIC WHERE event_type = 'flow_progress'
# MAGIC ORDER BY timestamp DESC
# MAGIC LIMIT 100;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 5.2 – Inspect expectation events

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     timestamp,
# MAGIC     event_type,
# MAGIC     message,
# MAGIC     details
# MAGIC FROM event_log('17587be6-97c1-4e64-bc56-b20b9ec38fbd')
# MAGIC WHERE event_type = 'flow_progress'
# MAGIC ORDER BY timestamp DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 5.3 – Inspect error events

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     timestamp,
# MAGIC     event_type,
# MAGIC     message,
# MAGIC     details
# MAGIC FROM event_log('17587be6-97c1-4e64-bc56-b20b9ec38fbd')
# MAGIC WHERE
# MAGIC     lower(message) LIKE '%error%'
# MAGIC     OR lower(message) LIKE '%fail%'
# MAGIC ORDER BY timestamp DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Create a reusable data-quality monitoring table
# MAGIC
# MAGIC Business checks:
# MAGIC - Null payment IDs.
# MAGIC - Duplicate payment IDs.
# MAGIC - Negative premium amounts.
# MAGIC - Total processed records.
# MAGIC - Total premium amount.

# COMMAND ----------

# MAGIC %md
# MAGIC Create a practice monitoring table:

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.fwd_step81_dq_monitoring
# MAGIC (
# MAGIC     check_name STRING,
# MAGIC     check_status STRING,
# MAGIC     failed_record_count BIGINT,
# MAGIC     checked_at TIMESTAMP,
# MAGIC     source_table STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6.1 – Run PySpark validation

# COMMAND ----------

from pyspark.sql import functions as F

TARGET_TABLE = (
    "insurance_dev.operations.fwd_payment_incremental_demo"
)

df = spark.table(TARGET_TABLE)

total_records = df.count()

null_payment_ids = (
    df.filter(F.col("payment_id").isNull()).count()
)

duplicate_payment_ids = (
    df.groupBy("payment_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

negative_amounts = (
    df.filter(F.col("amount") < 0).count()
)

print("Total records:", total_records)
print("Null payment IDs:", null_payment_ids)
print("Duplicate payment IDs:", duplicate_payment_ids)
print("Negative amounts:", negative_amounts)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6.2 – Store the monitoring results

# COMMAND ----------

monitoring_results = [
    (
        "NULL_PAYMENT_ID",
        "PASS" if null_payment_ids == 0 else "FAIL",
        null_payment_ids
    ),
    (
        "DUPLICATE_PAYMENT_ID",
        "PASS" if duplicate_payment_ids == 0 else "FAIL",
        duplicate_payment_ids
    ),
    (
        "NEGATIVE_AMOUNT",
        "PASS" if negative_amounts == 0 else "FAIL",
        negative_amounts
    )
]

monitoring_df = spark.createDataFrame(
    monitoring_results,
    [
        "check_name",
        "check_status",
        "failed_record_count"
    ]
).withColumn(
    "checked_at",
    F.current_timestamp()
).withColumn(
    "source_table",
    F.lit(TARGET_TABLE)
)

monitoring_df.write \
    .format("delta") \
    .mode("append") \
    .saveAsTable(
        "insurance_dev.operations.fwd_step81_dq_monitoring"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6.3 – View monitoring results

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     check_name,
# MAGIC     check_status,
# MAGIC     failed_record_count,
# MAGIC     checked_at
# MAGIC FROM insurance_dev.operations.fwd_step81_dq_monitoring
# MAGIC ORDER BY checked_at DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Monitor job runs using system tables

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7.1 – Check recent job runs

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     job_id,
# MAGIC     run_id,
# MAGIC     run_name,
# MAGIC     trigger_type,
# MAGIC     result_state,
# MAGIC     period_start_time,
# MAGIC     period_end_time
# MAGIC FROM system.lakeflow.job_run_timeline
# MAGIC WHERE period_start_time >= current_timestamp() - INTERVAL 7 DAYS
# MAGIC ORDER BY period_start_time DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7.2 – Monitor failures

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     job_id,
# MAGIC     run_id,
# MAGIC     result_state,
# MAGIC     termination_code,
# MAGIC     period_start_time,
# MAGIC     period_end_time
# MAGIC FROM system.lakeflow.job_run_timeline
# MAGIC WHERE result_state IS NOT NULL
# MAGIC   AND result_state <> 'SUCCEEDED'
# MAGIC   AND period_start_time >= current_timestamp() - INTERVAL 7 DAYS
# MAGIC ORDER BY period_start_time DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7.3 – Monitor individual task failures

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     job_id,
# MAGIC     job_run_id,
# MAGIC     run_id AS task_run_id,
# MAGIC     task_key,
# MAGIC     result_state,
# MAGIC     termination_code,
# MAGIC     period_start_time,
# MAGIC     period_end_time
# MAGIC FROM system.lakeflow.job_task_run_timeline
# MAGIC WHERE result_state IS NOT NULL
# MAGIC   AND result_state <> 'SUCCEEDED'
# MAGIC   AND period_start_time >= current_timestamp() - INTERVAL 7 DAYS
# MAGIC ORDER BY period_start_time DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7.4 – Check recent execution duration

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     job_id,
# MAGIC     job_run_id,
# MAGIC     task_key,
# MAGIC     SUM(
# MAGIC         unix_timestamp(period_end_time)
# MAGIC         - unix_timestamp(period_start_time)
# MAGIC     ) AS duration_seconds
# MAGIC FROM system.lakeflow.job_task_run_timeline
# MAGIC WHERE period_start_time >= current_timestamp() - INTERVAL 7 DAYS
# MAGIC GROUP BY
# MAGIC     job_id,
# MAGIC     job_run_id,
# MAGIC     task_key
# MAGIC ORDER BY duration_seconds DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC > 8. SLA monitoring – is the FWD pipeline on time?
# MAGIC
# MAGIC Suppose:
# MAGIC - Scheduled start: 2:00 AM.
# MAGIC - Expected completion: 4:00 AM.
# MAGIC - Actual completion: 4:20 AM.

# COMMAND ----------

# MAGIC %md
# MAGIC Example SLA calculation in SQL

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH run_summary AS (
# MAGIC     SELECT
# MAGIC         job_id,
# MAGIC         run_id,
# MAGIC         MAX(period_end_time) AS completed_at,
# MAGIC         MAX(result_state) AS result_state
# MAGIC     FROM system.lakeflow.job_run_timeline
# MAGIC     WHERE result_state IS NOT NULL
# MAGIC     GROUP BY job_id, run_id
# MAGIC ),
# MAGIC
# MAGIC sla_check AS (
# MAGIC     SELECT
# MAGIC         job_id,
# MAGIC         run_id,
# MAGIC         completed_at,
# MAGIC         result_state,
# MAGIC         to_date(
# MAGIC             from_utc_timestamp(
# MAGIC                 completed_at,
# MAGIC                 'Asia/Kolkata'
# MAGIC             )
# MAGIC         ) AS business_date
# MAGIC     FROM run_summary
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     job_id,
# MAGIC     run_id,
# MAGIC     result_state,
# MAGIC     completed_at,
# MAGIC     business_date,
# MAGIC     CASE
# MAGIC         WHEN result_state <> 'SUCCEEDED'
# MAGIC             THEN 'FAILED'
# MAGIC         WHEN from_utc_timestamp(
# MAGIC             completed_at,
# MAGIC             'Asia/Kolkata'
# MAGIC         ) >
# MAGIC         to_timestamp(
# MAGIC             concat(
# MAGIC                 CAST(business_date AS STRING),
# MAGIC                 ' 04:00:00'
# MAGIC             )
# MAGIC         )
# MAGIC             THEN 'SLA_BREACHED'
# MAGIC         ELSE 'SLA_MET'
# MAGIC     END AS sla_status
# MAGIC FROM sla_check
# MAGIC ORDER BY completed_at DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Data freshness monitoring

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     MAX(_ingestion_timestamp) AS latest_arrival_timestamp,
# MAGIC     current_timestamp() AS monitoring_timestamp,
# MAGIC     (
# MAGIC         unix_timestamp(current_timestamp())
# MAGIC         - unix_timestamp(MAX(_ingestion_timestamp))
# MAGIC     ) / 60 AS data_age_minutes
# MAGIC FROM insurance_dev.operations.fwd_payment_incremental_demo;

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Build an alert query for data-quality failures

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     check_name,
# MAGIC     check_status,
# MAGIC     failed_record_count,
# MAGIC     checked_at,
# MAGIC     source_table
# MAGIC FROM insurance_dev.operations.fwd_step81_dq_monitoring
# MAGIC WHERE check_status = 'FAIL'
# MAGIC ORDER BY checked_at DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Configure a SQL alert
# MAGIC
# MAGIC 1. Open Databricks SQL.
# MAGIC
# MAGIC 2. Create a query using the SQL above.
# MAGIC
# MAGIC 3. Save the query.
# MAGIC
# MAGIC 4. Create an alert from the saved query.
# MAGIC
# MAGIC 5. Configure the alert condition based on whether the query returns rows.
# MAGIC
# MAGIC 6. Select the notification destination.
# MAGIC 7. Set the evaluation schedule.
# MAGIC 8. Save and test the alert.

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Create the FWD monitoring dashboard

# COMMAND ----------

# MAGIC %md
# MAGIC Dashboard sections
# MAGIC - Job execution history
# MAGIC - Task failure analysis
# MAGIC - Pipeline duration trends
# MAGIC - Payment processing volume
# MAGIC - Data-quality check results
# MAGIC - Latest data arrival
# MAGIC - SLA status

# COMMAND ----------

# MAGIC %md
# MAGIC Dashboard creation steps
# MAGIC 1. Open Databricks Dashboards.
# MAGIC 2. Create a new AI/BI dashboard.
# MAGIC 3. Add the saved monitoring SQL queries as datasets.
# MAGIC 4. Add KPI visualizations for success and failure counts.
# MAGIC 5. Add a line chart for execution duration over time.
# MAGIC 6. Add a table for data-quality failures.
# MAGIC 7. Add a freshness KPI and SLA status.
# MAGIC 8. Publish the dashboard with appropriate access permissions.