# Databricks notebook source
# MAGIC %md
# MAGIC Step 35.1 – Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timezone

import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.2 – Define configurations

# COMMAND ----------

source_table = (
    "insurance_dev.silver.customer_scd2"
)

target_table = (
    "insurance_dev.mart.dim_customer"
)

audit_table = (
    "insurance_dev.operations.dimension_load_audit"
)

dimension_name = "customer"

run_id = str(uuid.uuid4())

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.3 – Verify source and target tables

# COMMAND ----------

for table_name in [source_table, target_table]:

    if not spark.catalog.tableExists(table_name):

        raise RuntimeError(
            f"Table not available: {table_name}"
        )

    print(f"AVAILABLE: {table_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Read and analyze Silver data
# MAGIC Step 35.4 – Read a fixed Silver snapshot

# COMMAND ----------

source_version = (

    spark.sql(
        f"DESCRIBE HISTORY {source_table}"
    )

    .agg(F.max("version"))

    .first()[0]

)

customer_df = (

    spark.read

    .format("delta")

    .option("versionAsOf", source_version)

    .table(source_table)

)

print("Source version:", source_version)

display(customer_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.5 – Verify source schema

# COMMAND ----------

customer_df.printSchema()
print(customer_df.columns)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.6 – Validate required columns

# COMMAND ----------

required_columns = [

    "customer_sk",
    "customer_id",
    "customer_name",
    "email",
    "phone",
    "region",
    "date_of_birth",
    "status",
    "effective_start_date",
    "effective_end_date",
    "is_active",
    "record_hash"

]

missing_columns = [

    column

    for column in required_columns

    if column not in customer_df.columns

]

if missing_columns:

    raise RuntimeError(
        f"Missing source columns: {missing_columns}"
    )

print("Source Schema Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Validate existing SCD Type 2 history
# MAGIC Before loading the Customer Dimension, we need to ensure that Silver history is correct.
# MAGIC Step 35.7 – Validate mandatory keys

# COMMAND ----------

invalid_key_df = (

    customer_df.filter(

        F.col("customer_sk").isNull()

        |

        (F.trim("customer_sk") == "")

        |

        F.col("customer_id").isNull()

        |

        (F.trim("customer_id") == "")

    )

)

if invalid_key_df.limit(1).count() > 0:

    display(invalid_key_df)

    raise RuntimeError(
        "Invalid customer keys detected"
    )

print("Customer Key Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.8 – Validate Surrogate Key uniqueness

# COMMAND ----------

duplicate_sk_df = (

    customer_df

    .groupBy("customer_sk")

    .count()

    .filter(F.col("count") > 1)

)

if duplicate_sk_df.limit(1).count() > 0:

    display(duplicate_sk_df)

    raise RuntimeError(
        "Duplicate customer surrogate keys"
    )

print("Surrogate Key Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.9 – Validate active customer records

# COMMAND ----------

invalid_active_df = (

    customer_df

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

print("Active Customer Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.10 – Validate effective dates

# COMMAND ----------

invalid_date_df = (

    customer_df.filter(

        F.col("effective_start_date").isNull()

        |

        F.col("is_active").isNull()

        |

        (

            F.col("effective_end_date").isNotNull()

            &

            (

                F.col("effective_end_date")

                <=

                F.col("effective_start_date")

            )

        )

        |

        (

            (F.col("is_active") == True)

            &

            F.col("effective_end_date").isNotNull()

        )

        |

        (

            (F.col("is_active") == False)

            &

            F.col("effective_end_date").isNull()

        )

    )

)

if invalid_date_df.limit(1).count() > 0:

    display(invalid_date_df)

    raise RuntimeError(
        "Invalid SCD effective dates"
    )

print("Effective Date Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.11 – Validate overlapping historical versions

# COMMAND ----------

window_spec = (

    Window

    .partitionBy("customer_id")

    .orderBy(
        "effective_start_date",
        "customer_sk"
    )

)

history_df = customer_df.withColumn(

    "next_start_date",

    F.lead("effective_start_date")

    .over(window_spec)

)

overlapping_df = (

    history_df.filter(

        F.col("next_start_date").isNotNull()

        &

        (

            F.col("effective_end_date").isNull()

            |

            (

                F.col("effective_end_date")

                >

                F.col("next_start_date")

            )

        )

    )

)

if overlapping_df.limit(1).count() > 0:

    display(overlapping_df)

    raise RuntimeError(
        "Overlapping customer history detected"
    )

print("Historical Overlap Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Prepare Customer Dimension data
# MAGIC Step 35.12 – Select required business columns

# COMMAND ----------

dimension_columns = [

    "customer_sk",
    "customer_id",
    "customer_name",
    "email",
    "phone",
    "region",
    "date_of_birth",
    "status",
    "effective_start_date",
    "effective_end_date",
    "is_active",
    "record_hash"

]

dimension_df = (

    customer_df

    .select(*dimension_columns)

)

display(dimension_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.13 – Add warehouse audit columns

# COMMAND ----------

dimension_df = (

    dimension_df

    .withColumn(
        "created_at",
        F.current_timestamp()
    )

    .withColumn(
        "updated_at",
        F.current_timestamp()
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Identify new, changed and unchanged records
# MAGIC Step 35.14 – Read existing Customer Dimension

# COMMAND ----------

target_df = spark.table(target_table)

target_count_before = target_df.count()

print(
    "Existing dimension records:",
    target_count_before
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.15 – Validate existing target keys

# COMMAND ----------

target_duplicate_df = (

    target_df

    .groupBy("customer_sk")

    .count()

    .filter(F.col("count") > 1)

)

if target_duplicate_df.limit(1).count() > 0:

    raise RuntimeError(
        "Target contains duplicate surrogate keys"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.16 – Identify new dimension versions

# COMMAND ----------

new_records_df = (

    dimension_df

    .join(

        target_df.select("customer_sk"),

        on="customer_sk",

        how="left_anti"

    )

)

new_count = new_records_df.count()

print("New dimension versions:", new_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.17 – Identify changed records

# COMMAND ----------

comparison_columns = [

    column

    for column in dimension_columns

    if column != "customer_sk"

]

change_condition = F.lit(False)

for column in comparison_columns:

    change_condition = (

        change_condition

        |

        ~F.col(f"s.{column}").eqNullSafe(

            F.col(f"t.{column}")

        )

    )

matched_df = (

    dimension_df.alias("s")

    .join(

        target_df.alias("t"),

        F.col("s.customer_sk")

        ==

        F.col("t.customer_sk"),

        "inner"

    )

)

changed_df = (

    matched_df

    .filter(change_condition)

    .select("s.*")

)

changed_count = changed_df.count()

print("Changed dimension versions:", changed_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.18 – Identify unchanged records

# COMMAND ----------

unchanged_df = (

    matched_df

    .filter(~change_condition)

    .select("s.*")

)

unchanged_count = unchanged_df.count()

print("Unchanged records:", unchanged_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.19 – Validate processing counts

# COMMAND ----------

source_count = dimension_df.count()

if source_count != (

    new_count

    + changed_count

    + unchanged_count

):

    raise RuntimeError(
        "Dimension classification mismatch"
    )

print("Classification Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Implement Delta MERGE
# MAGIC Step 35.20 – Create staging view

# COMMAND ----------

dimension_df.createOrReplaceTempView(

    "customer_dimension_staging"

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.21 – Generate dynamic comparison condition

# COMMAND ----------

merge_change_condition = " OR ".join(

    [

        f"NOT (t.`{column}` <=> s.`{column}`)"

        for column in comparison_columns

    ]

)

print(merge_change_condition)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.22 – Execute single MERGE query

# COMMAND ----------

spark.sql(f"""

MERGE INTO {target_table} t

USING customer_dimension_staging s

ON t.customer_sk = s.customer_sk


WHEN MATCHED

AND ({merge_change_condition})

THEN UPDATE SET

    t.customer_id = s.customer_id,

    t.customer_name = s.customer_name,

    t.email = s.email,

    t.phone = s.phone,

    t.region = s.region,

    t.date_of_birth = s.date_of_birth,

    t.status = s.status,

    t.effective_start_date =
        s.effective_start_date,

    t.effective_end_date =
        s.effective_end_date,

    t.is_active = s.is_active,

    t.record_hash = s.record_hash,

    t.updated_at = current_timestamp()


WHEN NOT MATCHED THEN INSERT *

""")

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Implement post-load validation
# MAGIC Step 35.23 – Validate target record count

# COMMAND ----------

final_df = spark.table(target_table)

target_count_after = final_df.count()

expected_count = (

    target_count_before + new_count

)

if target_count_after != expected_count:

    raise RuntimeError(
        "Target count reconciliation failed"
    )

print("Target Count Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.24 – Validate duplicate surrogate keys

# COMMAND ----------

duplicate_df = (

    final_df

    .groupBy("customer_sk")

    .count()

    .filter(F.col("count") > 1)

)

if duplicate_df.limit(1).count() > 0:

    raise RuntimeError(
        "Duplicate dimension records detected"
    )

print("Duplicate Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.25 – Validate source and target data

# COMMAND ----------

source_compare_df = (

    dimension_df

    .select(*dimension_columns)

)

target_compare_df = (

    final_df

    .select(*dimension_columns)

)

missing_df = (

    source_compare_df

    .exceptAll(target_compare_df)

)

unexpected_df = (

    target_compare_df

    .exceptAll(source_compare_df)

)

if (

    missing_df.limit(1).count() > 0

    or

    unexpected_df.limit(1).count() > 0

):

    raise RuntimeError(
        "Source and target reconciliation failed"
    )

print("Source Target Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.26 – Validate active and historical records

# COMMAND ----------

display(

    final_df

    .groupBy("is_active")

    .agg(

        F.count("*")
        .alias("total_records")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.27 – Verify one active record per customer

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     customer_id,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN is_active = true THEN 1
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS active_count
# MAGIC
# MAGIC FROM insurance_dev.mart.dim_customer
# MAGIC
# MAGIC GROUP BY customer_id
# MAGIC
# MAGIC HAVING active_count != 1;

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Create reusable Customer Dimension views
# MAGIC Step 35.28 – Create current customer view

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE VIEW
# MAGIC insurance_dev.mart.vw_current_customer
# MAGIC
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     customer_sk,
# MAGIC
# MAGIC     customer_id,
# MAGIC
# MAGIC     customer_name,
# MAGIC
# MAGIC     region,
# MAGIC
# MAGIC     status,
# MAGIC
# MAGIC     effective_start_date
# MAGIC
# MAGIC FROM insurance_dev.mart.dim_customer
# MAGIC
# MAGIC WHERE is_active = true;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.29 – Create historical customer view

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE VIEW
# MAGIC insurance_dev.mart.vw_historical_customer
# MAGIC
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     customer_sk,
# MAGIC
# MAGIC     customer_id,
# MAGIC
# MAGIC     customer_name,
# MAGIC
# MAGIC     region,
# MAGIC
# MAGIC     effective_start_date,
# MAGIC
# MAGIC     effective_end_date
# MAGIC
# MAGIC FROM insurance_dev.mart.dim_customer
# MAGIC
# MAGIC WHERE is_active = false;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.30 – Verify historical records

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.mart.dim_customer
# MAGIC
# MAGIC ORDER BY
# MAGIC
# MAGIC     customer_id,
# MAGIC
# MAGIC     effective_start_date;

# COMMAND ----------

# MAGIC %md
# MAGIC 14. Implement Dimension Load Audit
# MAGIC Step 35.31 – Create audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.dimension_load_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC
# MAGIC     dimension_name STRING,
# MAGIC
# MAGIC     source_table STRING,
# MAGIC
# MAGIC     target_table STRING,
# MAGIC
# MAGIC     source_version BIGINT,
# MAGIC
# MAGIC     source_count BIGINT,
# MAGIC
# MAGIC     target_count_before BIGINT,
# MAGIC
# MAGIC     inserted_count BIGINT,
# MAGIC
# MAGIC     updated_count BIGINT,
# MAGIC
# MAGIC     unchanged_count BIGINT,
# MAGIC
# MAGIC     target_count_after BIGINT,
# MAGIC
# MAGIC     active_count BIGINT,
# MAGIC
# MAGIC     historical_count BIGINT,
# MAGIC
# MAGIC     processing_status STRING,
# MAGIC
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.dimension_load_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC
# MAGIC     dimension_name STRING,
# MAGIC
# MAGIC     source_table STRING,
# MAGIC
# MAGIC     target_table STRING,
# MAGIC
# MAGIC     source_version BIGINT,
# MAGIC
# MAGIC     source_count BIGINT,
# MAGIC
# MAGIC     target_count_before BIGINT,
# MAGIC
# MAGIC     inserted_count BIGINT,
# MAGIC
# MAGIC     updated_count BIGINT,
# MAGIC
# MAGIC     unchanged_count BIGINT,
# MAGIC
# MAGIC     target_count_after BIGINT,
# MAGIC
# MAGIC     active_count BIGINT,
# MAGIC
# MAGIC     historical_count BIGINT,
# MAGIC
# MAGIC     processing_status STRING,
# MAGIC
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.32 – Calculate audit metrics

# COMMAND ----------

active_count = (

    final_df

    .filter(F.col("is_active") == True)

    .count()

)

historical_count = (

    final_df

    .filter(F.col("is_active") == False)

    .count()

)

if target_count_after != (

    active_count + historical_count

):

    raise RuntimeError(
        "Historical count reconciliation failed"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 35.33 – Store audit information

# COMMAND ----------

audit_data = [

    (

        run_id,

        dimension_name,

        source_table,

        target_table,

        source_version,

        source_count,

        target_count_before,

        new_count,

        changed_count,

        unchanged_count,

        target_count_after,

        active_count,

        historical_count,

        "SUCCESS",

        datetime.now(timezone.utc)

    )

]

audit_df = spark.createDataFrame(

    audit_data,

    spark.table(audit_table).schema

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
# MAGIC Step 35.34 – Rerun dimension loading

# COMMAND ----------

run_id = str(uuid.uuid4())

# COMMAND ----------

# MAGIC %md
# MAGIC 16. Verify Delta MERGE operation metrics
# MAGIC Step 35.35 – Check Delta history

# COMMAND ----------

display(

    spark.sql(

        f"DESCRIBE HISTORY {target_table}"

    )

    .select(

        "version",

        "timestamp",

        "operation",

        "operationMetrics"

    )

)