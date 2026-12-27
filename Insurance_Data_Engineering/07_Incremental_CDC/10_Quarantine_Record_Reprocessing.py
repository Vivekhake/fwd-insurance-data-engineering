# Databricks notebook source
# MAGIC %md
# MAGIC Step 31.1 – Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime, timezone

import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.2 – Define configurations

# COMMAND ----------

silver_table = (
    "insurance_dev.silver.customer_reprocess_test"
)

quarantine_table = (
    "insurance_dev.quarantine.customer_reprocess_test"
)

correction_table = (
    "insurance_dev.bronze.customer_corrections_test"
)

history_table = (
    "insurance_dev.operations.quarantine_attempt_history"
)

audit_table = (
    "insurance_dev.operations.quarantine_reprocess_audit"
)

run_id = str(uuid.uuid4())

batch_id = "CORRECTION_BATCH_001"

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Generate source customer data
# MAGIC Step 31.3 – Create 10,000 customer records

# COMMAND ----------

source_df = (

    spark.range(1, 10001)

    .withColumn(
        "source_record_id",
        F.concat(F.lit("SRC_"), F.col("id"))
    )

    .withColumn(
        "customer_id",
        F.concat(F.lit("C"), F.col("id"))
    )

    .withColumn(
        "customer_name",
        F.concat(F.lit("Customer "), F.col("id"))
    )

    .withColumn(
        "email",
        F.concat(
            F.lit("customer"),
            F.col("id"),
            F.lit("@example.com")
        )
    )

    .withColumn(
        "region",
        F.lit("JURONG")
    )

    .withColumn(
        "date_of_birth",
        F.lit("1995-01-01")
    )

    .withColumn(
        "updated_at",
        F.to_timestamp(
            F.lit("2026-12-09 10:00:00")
        )
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.4 – Introduce 500 invalid records

# COMMAND ----------

source_df = (

    source_df

    .withColumn(
        "customer_name",
        F.when(
            F.col("id").between(9501, 9600),
            F.lit(None).cast("string")
        ).otherwise(F.col("customer_name"))
    )

    .withColumn(
        "date_of_birth",
        F.when(
            F.col("id").between(9601, 9750),
            F.lit("INVALID_DATE")
        ).otherwise(F.col("date_of_birth"))
    )

    .withColumn(
        "email",
        F.when(
            F.col("id").between(9751, 9850),
            F.lit("invalid_email")
        ).otherwise(F.col("email"))
    )

    .withColumn(
        "region",
        F.when(
            F.col("id").between(9851, 9950),
            F.lit(None).cast("string")
        ).otherwise(F.col("region"))
    )

    .withColumn(
        "customer_id",
        F.when(
            F.col("id").between(9951, 10000),
            F.lit(None).cast("string")
        ).otherwise(F.col("customer_id"))
    )

    .drop("id")

)

display(source_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Implement reusable data quality framework
# MAGIC Step 31.5 – Create validation function

# COMMAND ----------

def validate_customer_data(df):

    rules = [

        F.when(
            F.col("customer_id").isNull() |
            (F.trim("customer_id") == ""),
            F.lit("INVALID_CUSTOMER_ID")
        ),

        F.when(
            F.col("customer_name").isNull() |
            (F.trim("customer_name") == ""),
            F.lit("MISSING_CUSTOMER_NAME")
        ),

        F.when(
            F.expr(
                "try_cast(date_of_birth AS DATE)"
            ).isNull(),
            F.lit("INVALID_DATE_OF_BIRTH")
        ),

        F.when(
            F.col("email").isNull() |
            (~F.col("email").rlike(
                r"^[^@\s]+@[^@\s]+\.[^@\s]+$"
            )),
            F.lit("INVALID_EMAIL")
        ),

        F.when(
            F.col("region").isNull() |
            (F.trim("region") == ""),
            F.lit("MISSING_REGION")
        )

    ]

    return (

        df

        .withColumn(
            "_dq_errors",
            F.filter(
                F.array(*rules),
                lambda x: x.isNotNull()
            )
        )

        .withColumn(
            "_dq_error_count",
            F.size("_dq_errors")
        )

        .withColumn(
            "_dq_status",
            F.when(
                F.col("_dq_error_count") == 0,
                "VALID"
            ).otherwise("INVALID")
        )

    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.6 – Execute data quality validation

# COMMAND ----------

validated_df = validate_customer_data(
    source_df
)

valid_df = validated_df.filter(
    F.col("_dq_status") == "VALID"
)

invalid_df = validated_df.filter(
    F.col("_dq_status") == "INVALID"
)

print("Source:", source_df.count())

print("Valid:", valid_df.count())

print("Invalid:", invalid_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Initialize Silver and Quarantine tables
# MAGIC Step 31.7 – Prepare valid Silver records

# COMMAND ----------

business_columns = [

    "source_record_id",
    "customer_id",
    "customer_name",
    "email",
    "region",
    "date_of_birth",
    "updated_at"

]

def prepare_silver(df):

    return (

        df.select(*business_columns)

        .withColumn(
            "date_of_birth",
            F.to_date("date_of_birth")
        )

        .withColumn(
            "email",
            F.lower(F.trim("email"))
        )

        .withColumn(
            "region",
            F.upper(F.trim("region"))
        )

        .withColumn(
            "_processing_run_id",
            F.lit(run_id)
        )

        .withColumn(
            "_processing_timestamp",
            F.current_timestamp()
        )

    )

# COMMAND ----------

initial_silver_df = prepare_silver(valid_df)

if not spark.catalog.tableExists(silver_table):

    (
        initial_silver_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(silver_table)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.8 – Prepare original rejected records

# COMMAND ----------

quarantine_df = (

    invalid_df

    .withColumn(
        "rejection_id",
        F.sha2(
            F.concat_ws(
                "|",
                F.lit("INITIAL_BATCH_001"),
                F.col("source_record_id")
            ),
            256
        )
    )

    .withColumn(
        "_quarantine_status",
        F.lit("PENDING")
    )

    .withColumn(
        "_retry_count",
        F.lit(0).cast("long")
    )

    .withColumn(
        "_quarantine_timestamp",
        F.current_timestamp()
    )

    .withColumn(
        "_resolved_timestamp",
        F.lit(None).cast("timestamp")
    )

    .withColumn(
        "_last_correction_batch",
        F.lit(None).cast("string")
    )

    .withColumn(
        "_last_reprocess_run_id",
        F.lit(None).cast("string")
    )

)

# COMMAND ----------

if not spark.catalog.tableExists(quarantine_table):

    (
        quarantine_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(quarantine_table)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.9 – Verify rejection reasons

# COMMAND ----------

display(

    spark.table(quarantine_table)

    .select(
        F.explode("_dq_errors").alias("error")
    )

    .groupBy("error")

    .count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Simulate corrected source records
# MAGIC Step 31.10 – Generate 450 corrected records

# COMMAND ----------

correction_df = (

    spark.range(9501, 9951)

    .withColumn(
        "source_record_id",
        F.concat(F.lit("SRC_"), F.col("id"))
    )

    .withColumn(
        "customer_id",
        F.concat(F.lit("C"), F.col("id"))
    )

    .withColumn(
        "customer_name",
        F.concat(F.lit("Customer "), F.col("id"))
    )

    .withColumn(
        "email",
        F.concat(
            F.lit("customer"),
            F.col("id"),
            F.lit("@example.com")
        )
    )

    .withColumn(
        "region",
        F.lit("JURONG")
    )

    .withColumn(
        "date_of_birth",
        F.lit("1995-01-01")
    )

    .withColumn(
        "updated_at",
        F.to_timestamp(
            F.lit("2026-12-11 10:00:00")
        )
    )

    .withColumn(
        "_correction_batch_id",
        F.lit(batch_id)
    )

    .drop("id")

)

print(correction_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.11 – Store corrections in Bronze

# COMMAND ----------

if not spark.catalog.tableExists(correction_table):

    (
        correction_df.limit(0)
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(correction_table)
    )

correction_df.createOrReplaceTempView(
    "customer_correction_staging"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.bronze.customer_corrections_test t
# MAGIC
# MAGIC USING customer_correction_staging s
# MAGIC
# MAGIC ON t.source_record_id = s.source_record_id
# MAGIC
# MAGIC AND t._correction_batch_id =
# MAGIC     s._correction_batch_id
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Identify records requiring reprocessing
# MAGIC Step 31.12 – Read pending Quarantine records

# COMMAND ----------

pending_df = (

    spark.table(quarantine_table)

    .filter(
        F.col("_quarantine_status").isin(
            "PENDING",
            "STILL_INVALID"
        )
    )

    .filter(
        ~F.col("_last_correction_batch")
        .eqNullSafe(F.lit(batch_id))
    )

    .select(
        "rejection_id",
        "source_record_id",
        "_retry_count"
    )

)

display(pending_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.13 – Read corrected records

# COMMAND ----------

corrections_df = (

    spark.table(correction_table)

    .filter(
        F.col("_correction_batch_id") == batch_id
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.14 – Validate correction uniqueness

# COMMAND ----------

duplicate_corrections = (

    corrections_df

    .groupBy("source_record_id")

    .count()

    .filter(F.col("count") > 1)

)

if duplicate_corrections.limit(1).count() > 0:

    raise RuntimeError(
        "Duplicate source correction records"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.15 – Match corrected records with Quarantine

# COMMAND ----------

reprocess_df = (

    pending_df

    .join(
        corrections_df,
        on="source_record_id",
        how="inner"
    )

)

display(reprocess_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.16 – Identify records without corrections

# COMMAND ----------

waiting_df = (

    pending_df

    .join(

        corrections_df.select(
            "source_record_id"
        ),

        on="source_record_id",

        how="left_anti"

    )

)

print("Waiting for corrections:", waiting_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Perform data quality revalidation
# MAGIC Step 31.17 – Revalidate corrected records

# COMMAND ----------

revalidated_df = validate_customer_data(
    reprocess_df
)

recovered_df = revalidated_df.filter(
    F.col("_dq_status") == "VALID"
)

still_invalid_df = revalidated_df.filter(
    F.col("_dq_status") == "INVALID"
)

print("Reprocessing:", reprocess_df.count())

print("Recovered:", recovered_df.count())

print("Still Invalid:", still_invalid_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.18 – Validate record reconciliation

# COMMAND ----------

reprocess_count = reprocess_df.count()

recovered_count = recovered_df.count()

still_invalid_count = still_invalid_df.count()

if reprocess_count != (
    recovered_count + still_invalid_count
):

    raise RuntimeError(
        "Reprocessing count mismatch"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Implement reprocessing error history
# MAGIC Step 31.19 – Create attempt history table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.quarantine_attempt_history
# MAGIC (
# MAGIC     rejection_id STRING,
# MAGIC     correction_batch_id STRING,
# MAGIC     run_id STRING,
# MAGIC     attempt_number BIGINT,
# MAGIC     validation_status STRING,
# MAGIC     validation_errors ARRAY<STRING>,
# MAGIC     corrected_payload STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.20 – Prepare attempt history

# COMMAND ----------

attempt_df = (

    revalidated_df

    .select(

        "rejection_id",

        F.col("_correction_batch_id")
        .alias("correction_batch_id"),

        F.lit(run_id).alias("run_id"),

        (F.col("_retry_count") + 1)
        .alias("attempt_number"),

        F.col("_dq_status")
        .alias("validation_status"),

        F.col("_dq_errors")
        .alias("validation_errors"),

        F.to_json(
            F.struct(*business_columns)
        ).alias("corrected_payload"),

        F.current_timestamp()
        .alias("execution_timestamp")

    )

)

attempt_df.createOrReplaceTempView(
    "quarantine_attempt_staging"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.operations.quarantine_attempt_history t
# MAGIC
# MAGIC USING quarantine_attempt_staging s
# MAGIC
# MAGIC ON t.rejection_id = s.rejection_id
# MAGIC
# MAGIC AND t.correction_batch_id =
# MAGIC     s.correction_batch_id
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Load recovered records into Silver
# MAGIC Step 31.21 – Prepare Silver staging

# COMMAND ----------

silver_recovery_df = prepare_silver(
    recovered_df
)

display(silver_recovery_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.22 – Validate customer ID uniqueness

# COMMAND ----------

duplicate_customer_df = (

    silver_recovery_df

    .groupBy("customer_id")

    .count()

    .filter(F.col("count") > 1)

)

if duplicate_customer_df.limit(1).count() > 0:

    raise RuntimeError(
        "Duplicate customer IDs in corrected data"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.23 – Create staging view

# COMMAND ----------

silver_recovery_df.createOrReplaceTempView(
    "silver_recovery_staging"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.24 – Implement Delta MERGE

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.silver.customer_reprocess_test t
# MAGIC
# MAGIC USING silver_recovery_staging s
# MAGIC
# MAGIC ON t.customer_id = s.customer_id
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC
# MAGIC AND s.updated_at > t.updated_at
# MAGIC
# MAGIC THEN UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC
# MAGIC THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC 14. Validate recovered Silver records
# MAGIC Step 31.25 – Perform record-level reconciliation

# COMMAND ----------

expected_df = silver_recovery_df.select(
    *business_columns
)

actual_df = (

    spark.table(silver_table)

    .join(

        expected_df.select("customer_id"),

        on="customer_id",

        how="left_semi"

    )

    .select(*business_columns)

)

if (

    expected_df.exceptAll(actual_df)
    .limit(1).count() > 0

    or

    actual_df.exceptAll(expected_df)
    .limit(1).count() > 0

):

    raise RuntimeError(
        "Recovered Silver data mismatch"
    )

print("Silver Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 15. Update Quarantine status
# MAGIC Step 31.26 – Prepare status update DataFrame

# COMMAND ----------

status_update_df = (

    revalidated_df

    .select(

        "rejection_id",

        F.col("_correction_batch_id")
        .alias("correction_batch_id"),

        F.when(
            F.col("_dq_status") == "VALID",
            F.lit("RESOLVED")
        ).otherwise(
            F.lit("STILL_INVALID")
        ).alias("new_status"),

        F.lit(run_id).alias("run_id")

    )

)

status_update_df.createOrReplaceTempView(
    "quarantine_status_staging"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.27 – Update original Quarantine records

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.quarantine.customer_reprocess_test t
# MAGIC
# MAGIC USING quarantine_status_staging s
# MAGIC
# MAGIC ON t.rejection_id = s.rejection_id
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC
# MAGIC AND t._quarantine_status IN
# MAGIC (
# MAGIC     'PENDING',
# MAGIC     'STILL_INVALID'
# MAGIC )
# MAGIC
# MAGIC AND NOT
# MAGIC (
# MAGIC     t._last_correction_batch
# MAGIC     <=> s.correction_batch_id
# MAGIC )
# MAGIC
# MAGIC THEN UPDATE SET
# MAGIC
# MAGIC     t._quarantine_status = s.new_status,
# MAGIC
# MAGIC     t._retry_count = t._retry_count + 1,
# MAGIC
# MAGIC     t._last_correction_batch =
# MAGIC         s.correction_batch_id,
# MAGIC
# MAGIC     t._last_reprocess_run_id = s.run_id,
# MAGIC
# MAGIC     t._resolved_timestamp =
# MAGIC
# MAGIC         CASE
# MAGIC
# MAGIC             WHEN s.new_status = 'RESOLVED'
# MAGIC
# MAGIC             THEN current_timestamp()
# MAGIC
# MAGIC             ELSE NULL
# MAGIC
# MAGIC         END;

# COMMAND ----------

# MAGIC %md
# MAGIC 16. Verify final output
# MAGIC Step 31.28 – Verify Silver record count

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT COUNT(*) AS total_customers
# MAGIC
# MAGIC FROM insurance_dev.silver.customer_reprocess_test;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.29 – Verify Quarantine status

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     _quarantine_status,
# MAGIC
# MAGIC     COUNT(*) AS total_records
# MAGIC
# MAGIC FROM insurance_dev.quarantine.customer_reprocess_test
# MAGIC
# MAGIC GROUP BY _quarantine_status;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.30 – Verify duplicate customer records

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     customer_id,
# MAGIC
# MAGIC     COUNT(*) AS duplicate_count
# MAGIC
# MAGIC FROM insurance_dev.silver.customer_reprocess_test
# MAGIC
# MAGIC GROUP BY customer_id
# MAGIC
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.31 – Verify original rejection history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     rejection_id,
# MAGIC
# MAGIC     source_record_id,
# MAGIC
# MAGIC     customer_id,
# MAGIC
# MAGIC     _dq_errors,
# MAGIC
# MAGIC     _quarantine_status,
# MAGIC
# MAGIC     _retry_count,
# MAGIC
# MAGIC     _resolved_timestamp
# MAGIC
# MAGIC FROM insurance_dev.quarantine.customer_reprocess_test;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.32 – Verify correction attempt history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     correction_batch_id,
# MAGIC
# MAGIC     validation_status,
# MAGIC
# MAGIC     COUNT(*) AS total_attempts
# MAGIC
# MAGIC FROM insurance_dev.operations.quarantine_attempt_history
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     correction_batch_id,
# MAGIC
# MAGIC     validation_status;

# COMMAND ----------

# MAGIC %md
# MAGIC 17. Implement reprocessing audit
# MAGIC Step 31.33 – Create audit table

# COMMAND ----------

# MAGIC     %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.quarantine_reprocess_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC     correction_batch_id STRING,
# MAGIC     attempted_count BIGINT,
# MAGIC     recovered_count BIGINT,
# MAGIC     still_invalid_count BIGINT,
# MAGIC     pending_count BIGINT,
# MAGIC     silver_count BIGINT,
# MAGIC     processing_status STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.34 – Calculate audit metrics

# COMMAND ----------

pending_count = (

    spark.table(quarantine_table)

    .filter(
        F.col("_quarantine_status").isin(
            "PENDING",
            "STILL_INVALID"
        )
    )

    .count()

)

silver_count = spark.table(silver_table).count()

resolved_count = (

    spark.table(quarantine_table)

    .filter(
        F.col("_quarantine_status") == "RESOLVED"
    )

    .count()

)

if resolved_count + pending_count != 500:

    raise RuntimeError(
        "Quarantine reconciliation failed"
    )

if silver_count != 9500 + resolved_count:

    raise RuntimeError(
        "Final Silver reconciliation failed"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 31.35 – Store audit information

# COMMAND ----------

audit_data = [

    (
        run_id,
        batch_id,
        reprocess_count,
        recovered_count,
        still_invalid_count,
        pending_count,
        silver_count,
        "SUCCESS",
        datetime.now(timezone.utc)
    )

]

audit_df = spark.createDataFrame(

    audit_data,

    schema=spark.table(audit_table).schema

)

(
    audit_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(audit_table)
)

display(audit_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 19. Quarantine monitoring and SLA management
# MAGIC Step 31.37 – Identify long-pending records

# COMMAND ----------

pending_monitor_df = (

    spark.table(quarantine_table)

    .filter(
        F.col("_quarantine_status").isin(
            "PENDING",
            "STILL_INVALID"
        )
    )

    .withColumn(

        "pending_days",

        F.datediff(
            F.current_date(),
            F.to_date("_quarantine_timestamp")
        )

    )

    .withColumn(

        "priority",

        F.when(
            F.col("pending_days") >= 7,
            "CRITICAL"
        )

        .when(
            F.col("pending_days") >= 3,
            "HIGH"
        )

        .otherwise("NORMAL")

    )

)

display(pending_monitor_df)