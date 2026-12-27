# Databricks notebook source
# MAGIC %md
# MAGIC Step 23.1 – Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from datetime import datetime, timezone

import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.2 – Define configurations

# COMMAND ----------

initial_source = (
    "insurance_dev.silver.customer_deduplicated"
)

incremental_source = (
    "insurance_dev.bronze.customer_incremental_raw"
)

target_table = (
    "insurance_dev.silver.customer_scd2"
)

control_table = (
    "insurance_dev.operations.watermark_control"
)

business_key = "customer_id"

tracked_columns = [
    "customer_name",
    "email",
    "phone",
    "region",
    "date_of_birth",
    "status"
]

run_id = str(uuid.uuid4())

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Implement hash-based change detection
# MAGIC Step 23.3 – Create reusable hash function

# COMMAND ----------

def add_record_hash(df, columns):

    return df.withColumn(

        "record_hash",

        F.sha2(

            F.to_json(

                F.struct(
                    *[F.col(c) for c in columns]
                ),

                {"ignoreNullFields": "false"}

            ),

            256

        )

    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.4 – Create surrogate key function

# COMMAND ----------

def add_customer_sk(df):

    return df.withColumn(

        "customer_sk",

        F.sha2(

            F.to_json(

                F.struct(

                    F.col("customer_id"),

                    F.col("effective_start_date")

                )

            ),

            256

        )

    )

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Initialize SCD Type 2 target table
# MAGIC Step 23.5 – Read existing customer records

# COMMAND ----------

customer_df = spark.table(initial_source)

customer_df = customer_df.select(

    "customer_id",

    *tracked_columns,

    "updated_at"

)

display(customer_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.6 – Add SCD Type 2 columns

# COMMAND ----------

initial_scd_df = add_record_hash(

    customer_df,

    tracked_columns

)

initial_scd_df = (

    initial_scd_df

    .withColumn(

        "effective_start_date",

        F.col("updated_at").cast("timestamp")

    )

    .withColumn(

        "effective_end_date",

        F.lit(None).cast("timestamp")

    )

    .withColumn(

        "is_active",

        F.lit(True)

    )

    .withColumn(

        "_created_run_id",

        F.lit(run_id)

    )

    .withColumn(

        "_updated_run_id",

        F.lit(run_id)

    )

)

initial_scd_df = add_customer_sk(
    initial_scd_df
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.7 – Validate initial records

# COMMAND ----------

invalid_initial = initial_scd_df.filter(

    F.col("customer_id").isNull() |

    (F.trim("customer_id") == "") |

    F.col("effective_start_date").isNull()

)

if invalid_initial.limit(1).count() > 0:

    raise RuntimeError(
        "Invalid initial customer records"
    )

# COMMAND ----------

duplicate_initial = (

    initial_scd_df

    .groupBy("customer_id")

    .count()

    .filter(F.col("count") > 1)

)

if duplicate_initial.limit(1).count() > 0:

    raise RuntimeError(
        "Duplicate initial customer IDs"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.8 – Create target Delta table

# COMMAND ----------

if not spark.catalog.tableExists(target_table):

    (

        initial_scd_df.write

        .format("delta")

        .mode("append")

        .saveAsTable(target_table)

    )

    print("Initial SCD Type 2 table created")

else:

    print("SCD Type 2 table already exists")

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Read incremental batch
# MAGIC Step 23.9 – Retrieve last successful watermark

# COMMAND ----------

watermark_rows = (

    spark.table(control_table)

    .filter(
        F.col("dataset_name") == "customer"
    )

    .select("last_watermark")

    .collect()

)

if len(watermark_rows) != 1:

    raise RuntimeError(
        "Expected one customer watermark"
    )

last_watermark = watermark_rows[0][0]

print("Last Watermark:", last_watermark)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.10 – Read incremental Bronze data

# COMMAND ----------

bronze_df = spark.table(incremental_source)

upper_watermark = (

    bronze_df

    .filter(
        F.col("updated_at") > F.lit(last_watermark)
    )

    .agg(F.max("_upper_watermark"))

    .first()[0]

)

print("Upper Watermark:", upper_watermark)

# COMMAND ----------

if upper_watermark is None:

    dbutils.notebook.exit(
        "No pending incremental records"
    )

# COMMAND ----------

incremental_df = bronze_df.filter(

    (F.col("updated_at") > F.lit(last_watermark)) &

    (F.col("updated_at") <= F.lit(upper_watermark))

)

display(incremental_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Incremental Silver validation
# MAGIC Step 23.11 – Clean incremental data

# COMMAND ----------

incoming_df = (

    incremental_df

    .select(
        "customer_id",
        *tracked_columns,
        "updated_at"
    )

    .withColumn(
        "customer_id",
        F.trim("customer_id")
    )

    .withColumn(
        "customer_name",
        F.initcap(F.trim("customer_name"))
    )

    .withColumn(
        "email",
        F.lower(F.trim("email"))
    )

    .withColumn(
        "phone",
        F.trim("phone")
    )

    .withColumn(
        "region",
        F.upper(F.trim("region"))
    )

    .withColumn(
        "status",
        F.upper(F.trim("status"))
    )

    .withColumn(
        "date_of_birth",
        F.expr("try_cast(date_of_birth AS DATE)")
    )

    .withColumn(
        "updated_at",
        F.expr("try_cast(updated_at AS TIMESTAMP)")
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.12 – Validate mandatory fields

# COMMAND ----------

invalid_df = incoming_df.filter(

    F.col("customer_id").isNull() |

    (F.col("customer_id") == "") |

    F.col("customer_name").isNull() |

    (F.col("customer_name") == "") |

    F.col("date_of_birth").isNull() |

    F.col("updated_at").isNull()

)

invalid_count = invalid_df.count()

if invalid_count > 0:

    display(invalid_df)

    raise RuntimeError(
        "Incremental data quality validation failed"
    )

print("Data Quality Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.13 – Validate incremental grain

# COMMAND ----------

duplicate_df = (

    incoming_df

    .groupBy("customer_id")

    .count()

    .filter(F.col("count") > 1)

)

if duplicate_df.limit(1).count() > 0:

    display(duplicate_df)

    raise RuntimeError(
        "Multiple customer changes in one batch"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Identify new, changed and unchanged records
# MAGIC Step 23.14 – Generate incoming record hash

# COMMAND ----------

incoming_df = add_record_hash(

    incoming_df,

    tracked_columns

)

display(incoming_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.15 – Read current active customer records

# COMMAND ----------

active_target_df = (

    spark.table(target_table)

    .filter(F.col("is_active") == True)

    .select(

        F.col("customer_id")
        .alias("target_customer_id"),

        F.col("record_hash")
        .alias("target_hash"),

        F.col("effective_start_date")
        .alias("target_start_date"),

        F.col("updated_at")
        .alias("target_updated_at")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.16 – Compare source and target

# COMMAND ----------

comparison_df = incoming_df.join(

    active_target_df,

    incoming_df.customer_id ==
    active_target_df.target_customer_id,

    "left"

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.17 – Classify operation types

# COMMAND ----------

classified_df = comparison_df.withColumn(

    "_scd_operation",

    F.when(

        F.col("target_customer_id").isNull(),

        "INSERT"

    )

    .when(

        F.col("updated_at") <
        F.col("target_updated_at"),

        "STALE"

    )

    .when(

        F.col("record_hash") ==
        F.col("target_hash"),

        "UNCHANGED"

    )

    .when(

        F.col("updated_at") <=
        F.col("target_start_date"),

        "CONFLICT"

    )

    .otherwise("UPDATE")

)

display(

    classified_df.select(

        "customer_id",

        "region",

        "record_hash",

        "target_hash",

        "_scd_operation"

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.18 – Handle conflicting and stale records

# COMMAND ----------

conflict_df = classified_df.filter(

    F.col("_scd_operation").isin(

        "STALE",

        "CONFLICT"

    )

)

if conflict_df.limit(1).count() > 0:

    display(conflict_df)

    raise RuntimeError(
        "Late or conflicting customer changes detected"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.19 – Prepare records to expire

# COMMAND ----------

source_columns = [

    "customer_id",

    *tracked_columns,

    "updated_at",

    "record_hash"

]

# COMMAND ----------

expire_df = (

    classified_df

    .filter(
        F.col("_scd_operation") == "UPDATE"
    )

    .select(*source_columns)

    .withColumn(
        "merge_key",
        F.col("customer_id")
    )

    .withColumn(
        "merge_action",
        F.lit("EXPIRE")
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.20 – Prepare new versions of changed customers

# COMMAND ----------

changed_insert_df = (

    classified_df

    .filter(
        F.col("_scd_operation") == "UPDATE"
    )

    .select(*source_columns)

    .withColumn(
        "merge_key",
        F.lit(None).cast("string")
    )

    .withColumn(
        "merge_action",
        F.lit("INSERT")
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.21 – Prepare completely new customers

# COMMAND ----------

new_insert_df = (

    classified_df

    .filter(
        F.col("_scd_operation") == "INSERT"
    )

    .select(*source_columns)

    .withColumn(
        "merge_key",
        F.col("customer_id")
    )

    .withColumn(
        "merge_action",
        F.lit("INSERT")
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.22 – Combine staging records

# COMMAND ----------

staged_df = (

    expire_df

    .unionByName(changed_insert_df)

    .unionByName(new_insert_df)

)

# COMMAND ----------

staged_df = (

    expire_df

    .unionByName(changed_insert_df)

    .unionByName(new_insert_df)

)

# COMMAND ----------

staged_df = staged_df.withColumn(

    "effective_start_date",

    F.col("updated_at")

)

staged_df = add_customer_sk(staged_df)

staged_df = staged_df.withColumn(

    "_run_id",

    F.lit(run_id)

)

display(staged_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Implement single Delta MERGE
# MAGIC Step 23.23 – Create staging temporary view

# COMMAND ----------

staged_df.createOrReplaceTempView(

    "customer_scd2_staging"

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.24 – Capture pre-MERGE counts

# COMMAND ----------

before_df = spark.table(target_table)

before_total = before_df.count()

before_active = before_df.filter(
    F.col("is_active") == True
).count()

new_count = classified_df.filter(
    F.col("_scd_operation") == "INSERT"
).count()

changed_count = classified_df.filter(
    F.col("_scd_operation") == "UPDATE"
).count()

unchanged_count = classified_df.filter(
    F.col("_scd_operation") == "UNCHANGED"
).count()

print("Before Total:", before_total)
print("Before Active:", before_active)
print("New Customers:", new_count)
print("Changed Customers:", changed_count)
print("Unchanged Customers:", unchanged_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.25 – Execute MERGE

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO insurance_dev.silver.customer_scd2 t
# MAGIC
# MAGIC USING customer_scd2_staging s
# MAGIC
# MAGIC ON t.customer_id = s.merge_key
# MAGIC AND t.is_active = true
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC AND s.merge_action = 'EXPIRE'
# MAGIC AND t.record_hash <> s.record_hash
# MAGIC AND s.updated_at > t.effective_start_date
# MAGIC
# MAGIC THEN UPDATE SET
# MAGIC
# MAGIC     t.is_active = false,
# MAGIC
# MAGIC     t.effective_end_date = s.updated_at,
# MAGIC
# MAGIC     t._updated_run_id = s._run_id
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC AND s.merge_action = 'INSERT'
# MAGIC
# MAGIC THEN INSERT
# MAGIC (
# MAGIC     customer_sk,
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     email,
# MAGIC     phone,
# MAGIC     region,
# MAGIC     date_of_birth,
# MAGIC     status,
# MAGIC     updated_at,
# MAGIC     record_hash,
# MAGIC     effective_start_date,
# MAGIC     effective_end_date,
# MAGIC     is_active,
# MAGIC     _created_run_id,
# MAGIC     _updated_run_id
# MAGIC )
# MAGIC
# MAGIC VALUES
# MAGIC (
# MAGIC     s.customer_sk,
# MAGIC     s.customer_id,
# MAGIC     s.customer_name,
# MAGIC     s.email,
# MAGIC     s.phone,
# MAGIC     s.region,
# MAGIC     s.date_of_birth,
# MAGIC     s.status,
# MAGIC     s.updated_at,
# MAGIC     s.record_hash,
# MAGIC     s.updated_at,
# MAGIC     NULL,
# MAGIC     true,
# MAGIC     s._run_id,
# MAGIC     s._run_id
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC 14. Post-MERGE validation
# MAGIC Step 23.26 – Validate total record count

# COMMAND ----------

final_df = spark.table(target_table)

after_total = final_df.count()

expected_total = (

    before_total +

    new_count +

    changed_count

)

if after_total != expected_total:

    raise RuntimeError(
        "Total record reconciliation failed"
    )

print("Total Record Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.27 – Validate active customer count

# COMMAND ----------

after_active = final_df.filter(

    F.col("is_active") == True

).count()

expected_active = before_active + new_count

if after_active != expected_active:

    raise RuntimeError(
        "Active customer reconciliation failed"
    )

print("Active Customer Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.28 – Validate one active record per customer

# COMMAND ----------

invalid_active_df = (

    final_df

    .groupBy("customer_id")

    .agg(

        F.sum(

            F.when(
                F.col("is_active") == True,
                1
            ).otherwise(0)

        ).alias("active_count")

    )

    .filter(F.col("active_count") != 1)

)

if invalid_active_df.limit(1).count() > 0:

    display(invalid_active_df)

    raise RuntimeError(
        "Invalid active customer versions"
    )

print("Active Version Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.29 – Validate effective dates

# COMMAND ----------

invalid_dates_df = final_df.filter(

    F.col("effective_start_date").isNull() |

    F.col("is_active").isNull() |

    (

        (F.col("is_active") == True) &

        F.col("effective_end_date").isNotNull()

    ) |

    (

        (F.col("is_active") == False) &

        (

            F.col("effective_end_date").isNull() |

            (
                F.col("effective_end_date") <=
                F.col("effective_start_date")
            )

        )

    )

)

if invalid_dates_df.limit(1).count() > 0:

    raise RuntimeError(
        "Invalid SCD effective dates"
    )

print("Effective Date Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.30 – Validate historical date overlaps

# COMMAND ----------

history_window = (

    Window

    .partitionBy("customer_id")

    .orderBy("effective_start_date")

)

overlap_df = (

    final_df

    .withColumn(

        "next_start_date",

        F.lead("effective_start_date")
        .over(history_window)

    )

    .filter(

        F.col("next_start_date").isNotNull() &

        (

            F.col("effective_end_date").isNull() |

            (
                F.col("effective_end_date") >
                F.col("next_start_date")
            )

        )

    )

)

if overlap_df.limit(1).count() > 0:

    display(overlap_df)

    raise RuntimeError(
        "Overlapping customer history detected"
    )

print("History Overlap Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 15. SCD processing audit management
# MAGIC Step 23.31 – Create audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.scd_processing_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC     dataset_name STRING,
# MAGIC     source_count BIGINT,
# MAGIC     new_count BIGINT,
# MAGIC     changed_count BIGINT,
# MAGIC     unchanged_count BIGINT,
# MAGIC     expired_count BIGINT,
# MAGIC     inserted_count BIGINT,
# MAGIC     target_count BIGINT,
# MAGIC     active_count BIGINT,
# MAGIC     lower_watermark TIMESTAMP,
# MAGIC     upper_watermark TIMESTAMP,
# MAGIC     processing_status STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.32 – Prepare audit results

# COMMAND ----------

audit_table = (
    "insurance_dev.operations.scd_processing_audit"
)

audit_data = [

    (

        run_id,

        "customer",

        incoming_df.count(),

        new_count,

        changed_count,

        unchanged_count,

        changed_count,

        new_count + changed_count,

        after_total,

        after_active,

        last_watermark,

        upper_watermark,

        "TARGET_VALIDATED",

        datetime.now(timezone.utc)

    )

]

audit_df = spark.createDataFrame(

    audit_data,

    schema=spark.table(audit_table).schema

)

display(audit_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.33 – Store audit history

# COMMAND ----------

(

    audit_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(audit_table)

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.34 – Prepare watermark update

# COMMAND ----------

watermark_update_df = spark.createDataFrame(

    [

        (

            "customer",

            last_watermark,

            upper_watermark,

            run_id

        )

    ],

    """
    dataset_name STRING,
    previous_watermark TIMESTAMP,
    new_watermark TIMESTAMP,
    run_id STRING
    """

)

watermark_update_df.createOrReplaceTempView(

    "customer_watermark_update"

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.35 – Update control table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.operations.watermark_control t
# MAGIC
# MAGIC USING customer_watermark_update s
# MAGIC
# MAGIC ON t.dataset_name = s.dataset_name
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC
# MAGIC AND t.last_watermark = s.previous_watermark
# MAGIC
# MAGIC AND s.new_watermark > t.last_watermark
# MAGIC
# MAGIC THEN UPDATE SET
# MAGIC
# MAGIC     t.last_watermark = s.new_watermark,
# MAGIC
# MAGIC     t.last_run_id = s.run_id,
# MAGIC
# MAGIC     t.last_success_timestamp = current_timestamp(),
# MAGIC
# MAGIC     t.processing_status = 'SUCCESS';

# COMMAND ----------

# MAGIC %md
# MAGIC Step 23.36 – Verify watermark commitment

# COMMAND ----------

committed_watermark = (

    spark.table(control_table)

    .filter(
        F.col("dataset_name") == "customer"
    )

    .select("last_watermark")

    .first()[0]

)

if committed_watermark != upper_watermark:

    raise RuntimeError(
        "Watermark commit verification failed"
    )

print("Watermark Commit SUCCESS")
print("New Watermark:", committed_watermark)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC UPDATE insurance_dev.operations.scd_processing_audit
# MAGIC
# MAGIC SET processing_status = 'SUCCESS'
# MAGIC
# MAGIC WHERE run_id IN
# MAGIC (
# MAGIC     SELECT run_id
# MAGIC     FROM customer_watermark_update
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC 17. Final output verification
# MAGIC Output 1 – Complete customer history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     customer_id,
# MAGIC
# MAGIC     customer_name,
# MAGIC
# MAGIC     region,
# MAGIC
# MAGIC     effective_start_date,
# MAGIC
# MAGIC     effective_end_date,
# MAGIC
# MAGIC     is_active
# MAGIC
# MAGIC FROM insurance_dev.silver.customer_scd2
# MAGIC
# MAGIC ORDER BY
# MAGIC
# MAGIC     customer_id,
# MAGIC
# MAGIC     effective_start_date;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 2 – Current customer records

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.silver.customer_scd2
# MAGIC
# MAGIC WHERE is_active = true;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 3 – Historical customer records

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.silver.customer_scd2
# MAGIC
# MAGIC WHERE is_active = false;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 4 – Point-in-time customer information

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     customer_id,
# MAGIC
# MAGIC     customer_name,
# MAGIC
# MAGIC     region
# MAGIC
# MAGIC FROM insurance_dev.silver.customer_scd2
# MAGIC
# MAGIC WHERE customer_id = 'C102'
# MAGIC
# MAGIC AND effective_start_date <=
# MAGIC     TIMESTAMP '2026-11-30 12:00:00'
# MAGIC
# MAGIC AND
# MAGIC (
# MAGIC     effective_end_date >
# MAGIC         TIMESTAMP '2026-11-30 12:00:00'
# MAGIC
# MAGIC     OR effective_end_date IS NULL
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC Output 5 – Delta transaction history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC insurance_dev.silver.customer_scd2;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 6 – Audit history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.scd_processing_audit
# MAGIC
# MAGIC ORDER BY execution_timestamp DESC;