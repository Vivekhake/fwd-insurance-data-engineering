# Databricks notebook source
# MAGIC %md
# MAGIC Step 25.1 – Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from datetime import datetime, timezone

import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.2 – Define configurations

# COMMAND ----------

initial_source = (
    "insurance_dev.silver.customer_scd2"
)

cdc_source = (
    "insurance_dev.bronze.customer_cdc_raw"
)

target_table = (
    "insurance_dev.silver.customer_soft_delete"
)

control_table = (
    "insurance_dev.operations.soft_delete_control"
)

audit_table = (
    "insurance_dev.operations.soft_delete_audit"
)

run_id = str(uuid.uuid4())

business_columns = [
    "customer_id",
    "customer_name",
    "email",
    "phone",
    "region",
    "date_of_birth",
    "status",
    "updated_at"
]

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Initialize Soft Delete target
# MAGIC Step 25.3 – Read initial customer data

# COMMAND ----------

customer_df = (

    spark.table(initial_source)

    .filter(F.col("is_active") == True)

    .select(*business_columns)

)

display(customer_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.4 – Add Soft Delete technical columns

# COMMAND ----------

initial_df = (

    customer_df

    .withColumn(
        "is_deleted",
        F.lit(False)
    )

    .withColumn(
        "deleted_at",
        F.lit(None).cast("timestamp")
    )

    .withColumn(
        "_last_commit_version",
        F.lit(-1).cast("long")
    )

    .withColumn(
        "_last_operation",
        F.lit("INITIAL_LOAD")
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

display(initial_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.5 – Create target Delta table

# COMMAND ----------

if not spark.catalog.tableExists(target_table):

    (
        initial_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(target_table)
    )

    print("Soft Delete target created")

else:

    print("Soft Delete target already exists")

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Create CDC control table
# MAGIC Step 25.6 – Create control table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.soft_delete_control
# MAGIC (
# MAGIC     dataset_name STRING,
# MAGIC     last_processed_version BIGINT,
# MAGIC     last_run_id STRING,
# MAGIC     last_success_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.7 – Initialize control record

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.operations.soft_delete_control t
# MAGIC
# MAGIC USING
# MAGIC (
# MAGIC     SELECT
# MAGIC         'customer_soft_delete' AS dataset_name,
# MAGIC         CAST(-1 AS BIGINT) AS last_processed_version,
# MAGIC         'INITIAL_LOAD' AS last_run_id,
# MAGIC         current_timestamp() AS last_success_timestamp
# MAGIC ) s
# MAGIC
# MAGIC ON t.dataset_name = s.dataset_name
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Read incremental CDC events
# MAGIC Step 25.8 – Retrieve last processed version

# COMMAND ----------

control_rows = (

    spark.table(control_table)

    .filter(
        F.col("dataset_name") ==
        "customer_soft_delete"
    )

    .select("last_processed_version")

    .collect()

)

if len(control_rows) != 1:

    raise RuntimeError(
        "Invalid Soft Delete control records"
    )

last_version = control_rows[0][0]

print("Last Processed Version:", last_version)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.9 – Capture latest available Bronze version

# COMMAND ----------

bronze_df = spark.table(cdc_source)

upper_version = (

    bronze_df

    .agg(F.max("_commit_version"))

    .first()[0]

)

if upper_version is None or upper_version <= last_version:

    dbutils.notebook.exit(
        "No pending CDC events"
    )

print("Starting Version:", last_version + 1)

print("Ending Version:", upper_version)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.10 – Read pending CDC records

# COMMAND ----------

pending_df = bronze_df.filter(

    (F.col("_commit_version") > last_version) &

    (F.col("_commit_version") <= upper_version)

)

display(pending_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.11 – Filter actionable events

# COMMAND ----------

actionable_df = pending_df.filter(

    F.col("_change_type").isin(

        "insert",

        "update_postimage",

        "delete"

    )

)

display(actionable_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Validate and deduplicate CDC events
# MAGIC Step 25.12 – Validate business keys

# COMMAND ----------

invalid_df = actionable_df.filter(

    F.col("customer_id").isNull() |

    (F.trim("customer_id") == "") |

    F.col("_commit_version").isNull() |

    F.col("_commit_timestamp").isNull()

)

if invalid_df.limit(1).count() > 0:

    display(invalid_df)

    raise RuntimeError(
        "Invalid CDC records"
    )

print("CDC Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.13 – Validate event ordering

# COMMAND ----------

ambiguous_df = (

    actionable_df

    .groupBy(
        "customer_id",
        "_commit_version"
    )

    .count()

    .filter(F.col("count") > 1)

)

if ambiguous_df.limit(1).count() > 0:

    raise RuntimeError(
        "Ambiguous CDC event ordering"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.14 – Identify latest event per customer

# COMMAND ----------

window_spec = (

    Window

    .partitionBy("customer_id")

    .orderBy(
        F.col("_commit_version").desc()
    )

)



# COMMAND ----------

latest_cdc_df = (

    actionable_df

    .withColumn(
        "_rn",
        F.row_number().over(window_spec)
    )

    .filter(F.col("_rn") == 1)

    .drop("_rn")

)

display(latest_cdc_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Implement Soft Delete using Delta MERGE
# MAGIC Step 25.15 – Prepare staging DataFrame

# COMMAND ----------

staged_df = (

    latest_cdc_df

    .select(

        *business_columns,

        "_change_type",

        "_commit_version",

        "_commit_timestamp"

    )

    .withColumn(
        "_run_id",
        F.lit(run_id)
    )

)

staged_df.createOrReplaceTempView(
    "customer_soft_delete_staging"
)

display(staged_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.16 – Understand MERGE conditions

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.17 – Execute single Delta MERGE

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO insurance_dev.silver.customer_soft_delete t
# MAGIC
# MAGIC USING customer_soft_delete_staging s
# MAGIC
# MAGIC ON t.customer_id = s.customer_id
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC
# MAGIC AND s._commit_version > t._last_commit_version
# MAGIC
# MAGIC AND s._change_type = 'delete'
# MAGIC
# MAGIC THEN UPDATE SET
# MAGIC
# MAGIC     t.is_deleted = true,
# MAGIC
# MAGIC     t.deleted_at = s._commit_timestamp,
# MAGIC
# MAGIC     t._last_commit_version = s._commit_version,
# MAGIC
# MAGIC     t._last_operation = 'DELETE',
# MAGIC
# MAGIC     t._processing_run_id = s._run_id,
# MAGIC
# MAGIC     t._processing_timestamp = current_timestamp()
# MAGIC
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC
# MAGIC AND s._commit_version > t._last_commit_version
# MAGIC
# MAGIC AND s._change_type IN ('insert', 'update_postimage')
# MAGIC
# MAGIC THEN UPDATE SET
# MAGIC
# MAGIC     t.customer_name = s.customer_name,
# MAGIC
# MAGIC     t.email = s.email,
# MAGIC
# MAGIC     t.phone = s.phone,
# MAGIC
# MAGIC     t.region = s.region,
# MAGIC
# MAGIC     t.date_of_birth = s.date_of_birth,
# MAGIC
# MAGIC     t.status = s.status,
# MAGIC
# MAGIC     t.updated_at = s.updated_at,
# MAGIC
# MAGIC     t.is_deleted = false,
# MAGIC
# MAGIC     t.deleted_at = NULL,
# MAGIC
# MAGIC     t._last_commit_version = s._commit_version,
# MAGIC
# MAGIC     t._last_operation = upper(s._change_type),
# MAGIC
# MAGIC     t._processing_run_id = s._run_id,
# MAGIC
# MAGIC     t._processing_timestamp = current_timestamp()
# MAGIC
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC
# MAGIC THEN INSERT
# MAGIC (
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     email,
# MAGIC     phone,
# MAGIC     region,
# MAGIC     date_of_birth,
# MAGIC     status,
# MAGIC     updated_at,
# MAGIC     is_deleted,
# MAGIC     deleted_at,
# MAGIC     _last_commit_version,
# MAGIC     _last_operation,
# MAGIC     _processing_run_id,
# MAGIC     _processing_timestamp
# MAGIC )
# MAGIC
# MAGIC VALUES
# MAGIC (
# MAGIC     s.customer_id,
# MAGIC     s.customer_name,
# MAGIC     s.email,
# MAGIC     s.phone,
# MAGIC     s.region,
# MAGIC     s.date_of_birth,
# MAGIC     s.status,
# MAGIC     s.updated_at,
# MAGIC     s._change_type = 'delete',
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN s._change_type = 'delete'
# MAGIC         THEN s._commit_timestamp
# MAGIC         ELSE NULL
# MAGIC     END,
# MAGIC
# MAGIC     s._commit_version,
# MAGIC     upper(s._change_type),
# MAGIC     s._run_id,
# MAGIC     current_timestamp()
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC Why are we checking commit versions?
# MAGIC s._commit_version > t._last_commit_version

# COMMAND ----------

# MAGIC %md
# MAGIC s._commit_version > t._last_commit_version
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Post-MERGE validation
# MAGIC Step 25.18 – Validate customer uniqueness

# COMMAND ----------

final_df = spark.table(target_table)

duplicate_df = (

    final_df

    .groupBy("customer_id")

    .count()

    .filter(F.col("count") > 1)

)

if duplicate_df.limit(1).count() > 0:

    raise RuntimeError(
        "Duplicate customer IDs detected"
    )

print("Customer Uniqueness SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.19 – Validate deletion flags

# COMMAND ----------

invalid_delete_df = final_df.filter(

    F.col("is_deleted").isNull() |

    (

        (F.col("is_deleted") == True) &

        F.col("deleted_at").isNull()

    ) |

    (

        (F.col("is_deleted") == False) &

        F.col("deleted_at").isNotNull()

    )

)

if invalid_delete_df.limit(1).count() > 0:

    raise RuntimeError(
        "Invalid deletion metadata"
    )

print("Deletion Metadata Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.20 – Validate processed CDC events

# COMMAND ----------

expected_df = latest_cdc_df.select(

    "customer_id",

    F.col("_commit_version")
    .alias("expected_version"),

    (
        F.col("_change_type") == "delete"
    ).alias("expected_deleted")

)

# COMMAND ----------

validation_df = expected_df.join(

    final_df.select(

        "customer_id",

        "_last_commit_version",

        "is_deleted"

    ),

    on="customer_id",

    how="left"

)

# COMMAND ----------

mismatch_df = validation_df.filter(

    F.col("_last_commit_version").isNull() |

    (
        F.col("_last_commit_version") !=
        F.col("expected_version")
    ) |

    (
        ~F.col("is_deleted").eqNullSafe(
            F.col("expected_deleted")
        )
    )

)

if mismatch_df.limit(1).count() > 0:

    display(mismatch_df)

    raise RuntimeError(
        "CDC reconciliation failed"
    )

print("CDC Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.21 – Validate current customer data
# MAGIC For this practical, we can compare the non-deleted customers with the current-state CDC table created in Step 24.

# COMMAND ----------

soft_current_df = (

    final_df

    .filter(F.col("is_deleted") == False)

    .select(*business_columns)

)

cdc_current_df = (

    spark.table(
        "insurance_dev.silver.customer_cdc_current"
    )

    .select(*business_columns)

)

# COMMAND ----------

missing_df = cdc_current_df.exceptAll(
    soft_current_df
)

extra_df = soft_current_df.exceptAll(
    cdc_current_df
)

if (

    missing_df.limit(1).count() > 0

    or

    extra_df.limit(1).count() > 0

):

    raise RuntimeError(
        "Current customer reconciliation failed"
    )

print("Current Customer Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Implement Gold layer filtering
# MAGIC Step 25.22 – Create current customer view

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE VIEW
# MAGIC insurance_dev.gold.active_customer_view
# MAGIC
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     customer_id,
# MAGIC
# MAGIC     customer_name,
# MAGIC
# MAGIC     email,
# MAGIC
# MAGIC     phone,
# MAGIC
# MAGIC     region,
# MAGIC
# MAGIC     date_of_birth,
# MAGIC
# MAGIC     status,
# MAGIC
# MAGIC     updated_at
# MAGIC
# MAGIC FROM insurance_dev.silver.customer_soft_delete
# MAGIC
# MAGIC WHERE is_deleted = false;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.23 – Create deletion monitoring report

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE VIEW
# MAGIC insurance_dev.gold.customer_deletion_summary
# MAGIC
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     region,
# MAGIC
# MAGIC     COUNT(*) AS total_customer_records,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN is_deleted = false
# MAGIC         THEN 1 ELSE 0 END
# MAGIC     ) AS available_customers,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN is_deleted = true
# MAGIC         THEN 1 ELSE 0 END
# MAGIC     ) AS deleted_customers
# MAGIC
# MAGIC FROM insurance_dev.silver.customer_soft_delete
# MAGIC
# MAGIC GROUP BY region;

# COMMAND ----------

# MAGIC %md
# MAGIC 14. Audit management
# MAGIC Step 25.24 – Create audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.soft_delete_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC     starting_version BIGINT,
# MAGIC     ending_version BIGINT,
# MAGIC     source_event_count BIGINT,
# MAGIC     actionable_event_count BIGINT,
# MAGIC     latest_delete_count BIGINT,
# MAGIC     total_target_count BIGINT,
# MAGIC     available_customer_count BIGINT,
# MAGIC     deleted_customer_count BIGINT,
# MAGIC     processing_status STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.25 – Calculate audit metrics

# COMMAND ----------

source_count = pending_df.count()

actionable_count = actionable_df.count()

latest_delete_count = latest_cdc_df.filter(

    F.col("_change_type") == "delete"

).count()

target_count = final_df.count()

available_count = final_df.filter(

    F.col("is_deleted") == False

).count()

deleted_count = final_df.filter(

    F.col("is_deleted") == True

).count()

# COMMAND ----------

if target_count != available_count + deleted_count:

    raise RuntimeError(
        "Customer count reconciliation failed"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.26 – Store audit history

# COMMAND ----------

audit_data = [

    (

        run_id,

        last_version + 1,

        upper_version,

        source_count,

        actionable_count,

        latest_delete_count,

        target_count,

        available_count,

        deleted_count,

        "TARGET_VALIDATED",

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
# MAGIC 15. Commit processed CDC version
# MAGIC Step 25.27 – Prepare control update

# COMMAND ----------

control_update_df = spark.createDataFrame(

    [
        (
            "customer_soft_delete",
            last_version,
            upper_version,
            run_id
        )
    ],

    """
    dataset_name STRING,
    previous_version LONG,
    new_version LONG,
    run_id STRING
    """

)

control_update_df.createOrReplaceTempView(
    "soft_delete_control_update"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.28 – Update control table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.operations.soft_delete_control t
# MAGIC
# MAGIC USING soft_delete_control_update s
# MAGIC
# MAGIC ON t.dataset_name = s.dataset_name
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC
# MAGIC AND t.last_processed_version = s.previous_version
# MAGIC
# MAGIC AND s.new_version > t.last_processed_version
# MAGIC
# MAGIC THEN UPDATE SET
# MAGIC
# MAGIC     t.last_processed_version = s.new_version,
# MAGIC
# MAGIC     t.last_run_id = s.run_id,
# MAGIC
# MAGIC     t.last_success_timestamp = current_timestamp();

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.29 – Verify checkpoint

# COMMAND ----------

committed_version = (

    spark.table(control_table)

    .filter(
        F.col("dataset_name") ==
        "customer_soft_delete"
    )

    .select("last_processed_version")

    .first()[0]

)

if committed_version != upper_version:

    raise RuntimeError(
        "Soft Delete checkpoint commit failed"
    )

print("Checkpoint Commit SUCCESS")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC UPDATE insurance_dev.operations.soft_delete_audit
# MAGIC
# MAGIC SET processing_status = 'SUCCESS'
# MAGIC
# MAGIC WHERE run_id IN
# MAGIC (
# MAGIC     SELECT run_id
# MAGIC     FROM soft_delete_control_update
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.30 – Create test table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.silver.customer_hard_delete_test
# MAGIC
# MAGIC USING DELTA
# MAGIC
# MAGIC AS
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.silver.customer_soft_delete;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.31 – Verify records before deletion

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records
# MAGIC
# MAGIC FROM insurance_dev.silver.customer_hard_delete_test;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.32 – Execute Hard Delete

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DELETE FROM
# MAGIC insurance_dev.silver.customer_hard_delete_test
# MAGIC
# MAGIC WHERE is_deleted = true;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.33 – Verify remaining records

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records
# MAGIC
# MAGIC FROM insurance_dev.silver.customer_hard_delete_test;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 25.34 – Verify Delta history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC insurance_dev.silver.customer_hard_delete_test;

# COMMAND ----------

# MAGIC %md
# MAGIC 17. Final output verification
# MAGIC Output 1 – Deleted customer records

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     region,
# MAGIC     is_deleted,
# MAGIC     deleted_at,
# MAGIC     _last_commit_version
# MAGIC
# MAGIC FROM insurance_dev.silver.customer_soft_delete
# MAGIC
# MAGIC WHERE is_deleted = true;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 2 – Current Gold customers

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.gold.active_customer_view;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 3 – Region-wise deletion report

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.gold.customer_deletion_summary;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 4 – Audit history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.soft_delete_audit
# MAGIC
# MAGIC ORDER BY execution_timestamp DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 5 – Control table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.soft_delete_control;