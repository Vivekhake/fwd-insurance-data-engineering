# Databricks notebook source
# MAGIC %md
# MAGIC Step 24.1 – Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from datetime import datetime, timezone

import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.2 – Define configurations

# COMMAND ----------

source_table = (
    "insurance_dev.landing.customer_cdc_source"
)

bronze_table = (
    "insurance_dev.bronze.customer_cdc_raw"
)

silver_table = (
    "insurance_dev.silver.customer_cdc_current"
)

control_table = (
    "insurance_dev.operations.cdc_version_control"
)

audit_table = (
    "insurance_dev.operations.cdc_processing_audit"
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
# MAGIC 9. Create CDC source table
# MAGIC Step 24.3 – Read existing customer data

# COMMAND ----------

customer_df = (
    spark.table(
        "insurance_dev.silver.customer_scd2"
    )
    .filter(F.col("is_active") == True)
    .select(*business_columns)
)

display(customer_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.4 – Create Delta source with CDF enabled

# COMMAND ----------

if not spark.catalog.tableExists(source_table):

    (
        customer_df.write
        .format("delta")
        .option("delta.enableChangeDataFeed", "true")
        .mode("append")
        .saveAsTable(source_table)
    )

    print("CDC source table created")

else:

    print("CDC source table already exists")

# COMMAND ----------

# MAGIC %md
# MAGIC Alternative: Enable CDF on an existing Delta table

# COMMAND ----------

# %sql

# ALTER TABLE insurance_dev.landing.customer_cdc_source

# SET TBLPROPERTIES
# (
#     delta.enableChangeDataFeed = true
# );

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.5 – Verify CDF configuration

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TBLPROPERTIES
# MAGIC insurance_dev.landing.customer_cdc_source;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.6 – Verify Delta transaction history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC insurance_dev.landing.customer_cdc_source;

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Create CDC control table
# MAGIC Step 24.7 – Create version control table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.cdc_version_control
# MAGIC (
# MAGIC     dataset_name STRING,
# MAGIC     source_table STRING,
# MAGIC     last_processed_version BIGINT,
# MAGIC     last_run_id STRING,
# MAGIC     last_success_timestamp TIMESTAMP,
# MAGIC     processing_status STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.8 – Initialize Silver target and control table

# COMMAND ----------

control_rows = (
    spark.table(control_table)
    .filter(F.col("dataset_name") == "customer_cdc")
    .collect()
)

if len(control_rows) > 1:
    raise RuntimeError("Duplicate CDC control records")

if not control_rows:

    if spark.catalog.tableExists(silver_table):
        raise RuntimeError(
            "Silver target exists without CDC control. "
            "Verify initialization before continuing."
        )

    initial_version = (
        spark.sql(
            f"DESCRIBE HISTORY {source_table}"
        )
        .agg(F.max("version"))
        .first()[0]
    )

    initial_snapshot = (
        spark.read
        .format("delta")
        .option("versionAsOf", initial_version)
        .table(source_table)
    )

    (
        initial_snapshot.write
        .format("delta")
        .mode("append")
        .saveAsTable(silver_table)
    )

    initial_control_df = spark.createDataFrame(
        [
            (
                "customer_cdc",
                source_table,
                initial_version,
                "INITIAL_LOAD",
                datetime.now(timezone.utc),
                "SUCCESS"
            )
        ],
        schema=spark.table(control_table).schema
    )

    (
        initial_control_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(control_table)
    )

    print("Initial Version:", initial_version)

else:

    print("CDC control already initialized")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.9 – Select existing customer IDs

# COMMAND ----------

test_customers = (
    spark.table(source_table)
    .select("customer_id")
    .distinct()
    .orderBy("customer_id")
    .limit(2)
    .collect()
)

if len(test_customers) < 2:
    raise RuntimeError(
        "At least two customers are required"
    )

update_customer_id = test_customers[0][0]

delete_customer_id = test_customers[1][0]

print("Update Customer:", update_customer_id)
print("Delete Customer:", delete_customer_id)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.10 – Perform INSERT operation

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO insurance_dev.landing.customer_cdc_source t
# MAGIC
# MAGIC USING
# MAGIC (
# MAGIC     SELECT
# MAGIC         'CDC_TEST_001' AS customer_id,
# MAGIC         'Vijay Kumar' AS customer_name,
# MAGIC         'vijay@example.com' AS email,
# MAGIC         '90000000' AS phone,
# MAGIC         'JURONG' AS region,
# MAGIC         DATE '1995-05-15' AS date_of_birth,
# MAGIC         'ACTIVE' AS status,
# MAGIC         current_timestamp() AS updated_at
# MAGIC ) s
# MAGIC
# MAGIC ON t.customer_id = s.customer_id
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.11 – Perform UPDATE operation

# COMMAND ----------

from delta.tables import DeltaTable

source_delta = DeltaTable.forName(
    spark,
    source_table
)

source_delta.update(

    condition=(
        (F.col("customer_id") == update_customer_id) &
        (~F.col("region").eqNullSafe("CDC_TEST_REGION"))
    ),

    set={
        "region": F.lit("CDC_TEST_REGION"),
        "updated_at": F.current_timestamp()
    }

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.12 – Perform DELETE operation

# COMMAND ----------

source_delta.delete(

    F.col("customer_id") == delete_customer_id

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.13 – Verify source transaction history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC insurance_dev.landing.customer_cdc_source;

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Read Delta Change Data Feed
# MAGIC Step 24.14 – Retrieve last processed version

# COMMAND ----------

control_rows = (
    spark.table(control_table)
    .filter(F.col("dataset_name") == "customer_cdc")
    .select("last_processed_version")
    .collect()
)

if len(control_rows) != 1:
    raise RuntimeError(
        "Expected exactly one CDC control record"
    )

last_processed_version = control_rows[0][0]

starting_version = last_processed_version + 1

print("Last Processed Version:", last_processed_version)
print("Starting Version:", starting_version)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.15 – Retrieve latest source version

# COMMAND ----------

ending_version = (
    spark.sql(
        f"DESCRIBE HISTORY {source_table}"
    )
    .agg(F.max("version"))
    .first()[0]
)

print("Ending Version:", ending_version)

# COMMAND ----------

if starting_version > ending_version:

    dbutils.notebook.exit(
        "No new CDC versions available"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.16 – Read incremental change events

# COMMAND ----------

cdf_df = (

    spark.read

    .format("delta")

    .option("readChangeFeed", "true")

    .option("startingVersion", starting_version)

    .option("endingVersion", ending_version)

    .table(source_table)

)

display(cdf_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Analyze CDC records
# MAGIC Step 24.17 – Verify change types

# COMMAND ----------

display(

    cdf_df

    .select(
        "customer_id",
        "customer_name",
        "region",
        "_change_type",
        "_commit_version",
        "_commit_timestamp"
    )

    .orderBy(
        "_commit_version",
        "customer_id"
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.18 – Calculate operation-wise counts

# COMMAND ----------

display(

    cdf_df

    .groupBy("_change_type")

    .count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.19 – Read CDF using SQL

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM table_changes(
# MAGIC     'insurance_dev.landing.customer_cdc_source',
# MAGIC     1,
# MAGIC     3
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.19 – Read CDF using SQL

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM table_changes(
# MAGIC     'insurance_dev.landing.customer_cdc_source',
# MAGIC     1,
# MAGIC     3
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC 14. Store CDC records in Bronze
# MAGIC Step 24.20 – Generate unique event identifier

# COMMAND ----------

bronze_cdc_df = (

    cdf_df

    .withColumn(

        "_cdc_event_id",

        F.sha2(

            F.to_json(

                F.struct(
                    "customer_id",
                    "_commit_version",
                    "_change_type"
                )

            ),

            256

        )

    )

    .withColumn(
        "_batch_id",
        F.lit(run_id)
    )

    .withColumn(
        "_ingestion_timestamp",
        F.current_timestamp()
    )

    .withColumn(
        "_load_type",
        F.lit("CDC")
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.21 – Validate CDC event uniqueness

# COMMAND ----------

duplicate_events = (

    bronze_cdc_df

    .groupBy("_cdc_event_id")

    .count()

    .filter(F.col("count") > 1)

)

if duplicate_events.limit(1).count() > 0:

    raise RuntimeError(
        "Duplicate CDC event identifiers"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.22 – Create Bronze target

# COMMAND ----------

if not spark.catalog.tableExists(bronze_table):

    (
        bronze_cdc_df.limit(0)
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(bronze_table)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.23 – Implement idempotent Bronze MERGE

# COMMAND ----------

bronze_cdc_df.createOrReplaceTempView(
    "customer_cdc_staging"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO insurance_dev.bronze.customer_cdc_raw t
# MAGIC
# MAGIC USING customer_cdc_staging s
# MAGIC
# MAGIC ON t._cdc_event_id = s._cdc_event_id
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC
# MAGIC INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.24 – Validate Bronze ingestion

# COMMAND ----------

stored_cdc_df = (

    spark.table(bronze_table)

    .filter(

        F.col("_commit_version").between(
            starting_version,
            ending_version
        )

    )

)

source_count = cdf_df.count()

bronze_count = stored_cdc_df.count()

if source_count != bronze_count:

    raise RuntimeError(
        "CDC Bronze reconciliation failed"
    )

print("Source CDC Events:", source_count)
print("Bronze CDC Events:", bronze_count)
print("Bronze Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 15. Implement Silver CDC processing
# MAGIC Step 24.25 – Filter actionable CDC records

# COMMAND ----------

actionable_df = stored_cdc_df.filter(

    F.col("_change_type").isin(

        "insert",

        "update_postimage",

        "delete"

    )

)

display(actionable_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.26 – Validate business keys and event ordering

# COMMAND ----------

invalid_keys = actionable_df.filter(

    F.col("customer_id").isNull() |

    (F.trim("customer_id") == "")

)

if invalid_keys.limit(1).count() > 0:
    raise RuntimeError("Invalid CDC customer IDs")

# COMMAND ----------

ambiguous_events = (

    actionable_df

    .groupBy(
        "customer_id",
        "_commit_version"
    )

    .count()

    .filter(F.col("count") > 1)

)

if ambiguous_events.limit(1).count() > 0:

    raise RuntimeError(
        "Ambiguous CDC event ordering"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.27 – Retrieve latest change per customer

# COMMAND ----------

window_spec = (

    Window

    .partitionBy("customer_id")

    .orderBy(
        F.col("_commit_version").desc()
    )

)

# COMMAND ----------

latest_changes_df = (

    actionable_df

    .withColumn(
        "_rn",
        F.row_number().over(window_spec)
    )

    .filter(F.col("_rn") == 1)

    .drop("_rn")

)

display(latest_changes_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 16. Apply INSERT, UPDATE and DELETE using single MERGE
# MAGIC Step 24.28 – Prepare Silver staging

# COMMAND ----------

silver_staging_df = latest_changes_df.select(

    *business_columns,

    "_change_type",

    "_commit_version"

)

silver_staging_df.createOrReplaceTempView(
    "customer_cdc_silver_staging"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.29 – Execute CDC MERGE

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO insurance_dev.silver.customer_cdc_current t
# MAGIC
# MAGIC USING customer_cdc_silver_staging s
# MAGIC
# MAGIC ON t.customer_id = s.customer_id
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC AND s._change_type = 'delete'
# MAGIC
# MAGIC THEN DELETE
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC AND s._change_type IN
# MAGIC (
# MAGIC     'insert',
# MAGIC     'update_postimage'
# MAGIC )
# MAGIC
# MAGIC THEN UPDATE SET
# MAGIC
# MAGIC     t.customer_name = s.customer_name,
# MAGIC     t.email = s.email,
# MAGIC     t.phone = s.phone,
# MAGIC     t.region = s.region,
# MAGIC     t.date_of_birth = s.date_of_birth,
# MAGIC     t.status = s.status,
# MAGIC     t.updated_at = s.updated_at
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC AND s._change_type IN
# MAGIC (
# MAGIC     'insert',
# MAGIC     'update_postimage'
# MAGIC )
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
# MAGIC     updated_at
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
# MAGIC     s.updated_at
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC 17. Source-to-target reconciliation
# MAGIC Step 24.30 – Read source snapshot

# COMMAND ----------

expected_source_df = (

    spark.read

    .format("delta")

    .option("versionAsOf", ending_version)

    .table(source_table)

    .select(*business_columns)

)

# COMMAND ----------

actual_target_df = (

    spark.table(silver_table)

    .select(*business_columns)

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.31 – Validate record counts

# COMMAND ----------

expected_count = expected_source_df.count()

actual_count = actual_target_df.count()

if expected_count != actual_count:

    raise RuntimeError(
        "CDC Silver count reconciliation failed"
    )

print("Expected Count:", expected_count)
print("Actual Count:", actual_count)
print("Count Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.32 – Validate complete data reconciliation

# COMMAND ----------

missing_records = (

    expected_source_df

    .exceptAll(actual_target_df)

)

extra_records = (

    actual_target_df

    .exceptAll(expected_source_df)

)

if (

    missing_records.limit(1).count() > 0

    or

    extra_records.limit(1).count() > 0

):

    display(missing_records)

    display(extra_records)

    raise RuntimeError(
        "Source and target data mismatch"
    )

print("Complete Data Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 18. CDC audit management
# MAGIC Step 24.33 – Create audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.cdc_processing_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC     dataset_name STRING,
# MAGIC     starting_version BIGINT,
# MAGIC     ending_version BIGINT,
# MAGIC     source_event_count BIGINT,
# MAGIC     bronze_event_count BIGINT,
# MAGIC     insert_events BIGINT,
# MAGIC     update_events BIGINT,
# MAGIC     delete_events BIGINT,
# MAGIC     preimage_events BIGINT,
# MAGIC     target_count BIGINT,
# MAGIC     processing_status STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.34 – Calculate audit metrics

# COMMAND ----------

event_counts = {

    row["_change_type"]: row["count"]

    for row in (

        stored_cdc_df

        .groupBy("_change_type")

        .count()

        .collect()

    )

}

print(event_counts)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.35 – Store audit results

# COMMAND ----------

audit_data = [

    (

        run_id,

        "customer_cdc",

        starting_version,

        ending_version,

        source_count,

        bronze_count,

        event_counts.get("insert", 0),

        event_counts.get("update_postimage", 0),

        event_counts.get("delete", 0),

        event_counts.get("update_preimage", 0),

        actual_count,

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

# COMMAND ----------

# MAGIC %md
# MAGIC 19. Commit CDC processed version
# MAGIC Step 24.36 – Prepare control update

# COMMAND ----------

version_update_df = spark.createDataFrame(

    [

        (

            "customer_cdc",

            last_processed_version,

            ending_version,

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

version_update_df.createOrReplaceTempView(
    "cdc_version_update"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.37 – Update control table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.operations.cdc_version_control t
# MAGIC
# MAGIC USING cdc_version_update s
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
# MAGIC     t.last_success_timestamp = current_timestamp(),
# MAGIC
# MAGIC     t.processing_status = 'SUCCESS';

# COMMAND ----------

# MAGIC %md
# MAGIC Step 24.38 – Verify version commitment

# COMMAND ----------

committed_version = (

    spark.table(control_table)

    .filter(
        F.col("dataset_name") == "customer_cdc"
    )

    .select("last_processed_version")

    .first()[0]

)

if committed_version != ending_version:

    raise RuntimeError(
        "CDC version commitment failed"
    )

print("CDC Version Commit SUCCESS")

print("Last Processed Version:", committed_version)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC UPDATE insurance_dev.operations.cdc_processing_audit
# MAGIC
# MAGIC SET processing_status = 'SUCCESS'
# MAGIC
# MAGIC WHERE run_id IN
# MAGIC (
# MAGIC     SELECT run_id
# MAGIC     FROM cdc_version_update
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC 20. Final output verification
# MAGIC Output 1 – Verify Bronze CDC records

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     region,
# MAGIC     _change_type,
# MAGIC     _commit_version,
# MAGIC     _commit_timestamp
# MAGIC
# MAGIC FROM insurance_dev.bronze.customer_cdc_raw
# MAGIC
# MAGIC ORDER BY _commit_version;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 2 – Verify Silver current-state table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.silver.customer_cdc_current;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 3 – Verify CDC control table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.cdc_version_control;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 4 – Verify audit history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.cdc_processing_audit
# MAGIC
# MAGIC ORDER BY execution_timestamp DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 5 – Expected execution summary