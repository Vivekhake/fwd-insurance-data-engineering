# Databricks notebook source
# MAGIC %md
# MAGIC Step 22.1 – Import required libraries

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    lit,
    max as spark_max,
    current_timestamp,
    expr
)

import uuid

from datetime import datetime, timezone

# COMMAND ----------

# MAGIC %md
# MAGIC Step 22.2 – Create simulated source table

# COMMAND ----------

customer_source_df = spark.table(
    "insurance_dev.silver.customer_deduplicated"
).select(
    "customer_id",
    "customer_name",
    "email",
    "phone",    
    "region",
    "date_of_birth",
    "status",
    "updated_at"
)

# COMMAND ----------

source_table = (
    "insurance_dev.landing.customer_source_sim"
)

if not spark.catalog.tableExists(source_table):

    (
        customer_source_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(source_table)
    )

    print("Source table created")

else:

    print("Source table already exists")    

# COMMAND ----------

# MAGIC %md
# MAGIC Step 22.3 – Create Watermark Control Table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.watermark_control
# MAGIC (
# MAGIC     dataset_name STRING,
# MAGIC     source_table STRING,
# MAGIC     watermark_column STRING,
# MAGIC     last_watermark TIMESTAMP,
# MAGIC     last_run_id STRING,
# MAGIC     last_success_timestamp TIMESTAMP,
# MAGIC     processing_status STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 22.4 – Initialize watermark

# COMMAND ----------

initial_watermark = (
    customer_source_df
    .agg(spark_max("updated_at"))
    .first()[0]
)

if initial_watermark is None:
    raise RuntimeError(
        "Initial watermark is NULL"
    )

print("Initial Watermark:", initial_watermark)

# COMMAND ----------

initial_data = [
    (
        "customer",
        source_table,
        "updated_at",
        initial_watermark,
        "INITIAL_LOAD",
        datetime.now(timezone.utc),
        "SUCCESS"
    )
]

control_schema = spark.table(
    "insurance_dev.operations.watermark_control"
).schema

initial_control_df = spark.createDataFrame(
    initial_data,
    schema=control_schema
)

initial_control_df.createOrReplaceTempView(
    "watermark_initial_input"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.operations.watermark_control t
# MAGIC
# MAGIC USING watermark_initial_input s
# MAGIC
# MAGIC ON t.dataset_name = s.dataset_name
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Simulate new and updated source records
# MAGIC Step 22.5 – Read incremental source file

# COMMAND ----------

incremental_path = (
    "/Volumes/insurance_dev/landing/"
    "incoming_files/incremental/customer/"
    "customer_incremental.csv"
)

incoming_df = (
    spark.read
    .format("csv")
    .option("header", True)
    .option("inferSchema", False)
    .load(incremental_path)
)

display(incoming_df)

incoming_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 22.6 – Standardize incremental source data

# COMMAND ----------

from pyspark.sql.functions import (
    trim,
    upper,
    lower,
    initcap
)

incoming_df = (
    incoming_df

    .withColumn(
        "customer_id",
        trim(col("customer_id"))
    )

    .withColumn(
        "customer_name",
        initcap(trim(col("customer_name")))
    )

    .withColumn(
        "email",
        lower(trim(col("email")))
    )

    .withColumn(
        "region",
        upper(trim(col("region")))
    )

    .withColumn(
        "status",
        upper(trim(col("status")))
    )

    .withColumn(
        "date_of_birth",
        expr("try_cast(date_of_birth AS DATE)")
    )

    .withColumn(
        "updated_at",
        expr("try_cast(updated_at AS TIMESTAMP)")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC     Step 22.7 – Validate incoming records

# COMMAND ----------

invalid_df = incoming_df.filter(

    col("customer_id").isNull() |

    (col("customer_id") == "") |

    col("updated_at").isNull()

)

if invalid_df.limit(1).count() > 0:

    display(invalid_df)

    raise RuntimeError(
        "Invalid incremental records"
    )

# COMMAND ----------

duplicate_df = (
    incoming_df
    .groupBy("customer_id")
    .count()
    .filter(col("count") > 1)
)

if duplicate_df.limit(1).count() > 0:

    raise RuntimeError(
        "Duplicate incoming customer IDs"
    )

print("Incremental Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 22.8 – Apply source changes

# COMMAND ----------

incoming_df.createOrReplaceTempView(
    "customer_source_changes"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.landing.customer_source_sim t
# MAGIC
# MAGIC USING customer_source_changes s
# MAGIC
# MAGIC ON t.customer_id = s.customer_id
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC AND s.updated_at > t.updated_at
# MAGIC
# MAGIC THEN UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC
# MAGIC THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Implement incremental extraction
# MAGIC Step 22.9 – Retrieve last successful watermark

# COMMAND ----------

watermark_rows = (

    spark.table(
        "insurance_dev.operations.watermark_control"
    )

    .filter(
        col("dataset_name") == "customer"
    )

    .select("last_watermark")

    .collect()

)

if len(watermark_rows) != 1:

    raise RuntimeError(
        "Expected exactly one watermark record"
    )

last_watermark = watermark_rows[0][0]

print("Last Watermark:", last_watermark)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 22.10 – Capture source upper watermark

# COMMAND ----------

source_df = spark.table(
    "insurance_dev.landing.customer_source_sim"
)

upper_watermark = (

    source_df

    .agg(spark_max("updated_at"))

    .first()[0]

)

print("Lower Watermark:", last_watermark)

print("Upper Watermark:", upper_watermark)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 22.11 – Filter incremental records

# COMMAND ----------

incremental_df = source_df.filter(

    (col("updated_at") > lit(last_watermark)) &

    (col("updated_at") <= lit(upper_watermark))

)

display(incremental_df)

incremental_count = incremental_df.count()

print("Incremental Count:", incremental_count)

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Identify INSERT and UPDATE records
# MAGIC Step 22.12 – Identify new customers

# COMMAND ----------

target_df = spark.table(
    "insurance_dev.silver.customer_deduplicated"
)

target_keys = target_df.select(
    "customer_id"
).distinct()

# COMMAND ----------

new_customer_df = incremental_df.join(

    target_keys,

    on="customer_id",

    how="left_anti"

)

display(new_customer_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 22.13 – Identify existing customers

# COMMAND ----------

existing_customer_df = incremental_df.join(

    target_keys,

    on="customer_id",

    how="left_semi"

)

display(existing_customer_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 22.14 – Add operation type

# COMMAND ----------

new_customer_df = new_customer_df.withColumn(
    "_operation_type",
    lit("INSERT")
)

existing_customer_df = (
    existing_customer_df.withColumn(
        "_operation_type",
        lit("UPDATE_CANDIDATE")
    )
)

final_incremental_df = (
    new_customer_df.unionByName(
        existing_customer_df
    )
)

display(final_incremental_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Store incremental data in Bronze
# MAGIC Step 22.15 – Add ingestion metadata

# COMMAND ----------

run_id = str(uuid.uuid4())

final_incremental_df = (

    final_incremental_df

    .withColumn(
        "_batch_id",
        lit(run_id)
    )

    .withColumn(
        "_load_type",
        lit("INCREMENTAL")
    )

    .withColumn(
        "_source_system",
        lit("DATABASE_SIMULATION")
    )

    .withColumn(
        "_ingestion_timestamp",
        current_timestamp()
    )

    .withColumn(
        "_lower_watermark",
        lit(last_watermark)
    )

    .withColumn(
        "_upper_watermark",
        lit(upper_watermark)
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 22.16 – Implement idempotent Bronze write

# COMMAND ----------

bronze_target = (
    "insurance_dev.bronze.customer_incremental_raw"
)

if not spark.catalog.tableExists(bronze_target):

    (
        final_incremental_df.limit(0)
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(bronze_target)
    )

# COMMAND ----------

final_incremental_df.createOrReplaceTempView(
    "customer_incremental_input"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.bronze.customer_incremental_raw t
# MAGIC
# MAGIC USING customer_incremental_input s
# MAGIC
# MAGIC ON t.customer_id = s.customer_id
# MAGIC
# MAGIC AND t.updated_at = s.updated_at
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC
# MAGIC INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Incremental reconciliation
# MAGIC Step 22.17 – Validate Bronze records

# COMMAND ----------

stored_incremental_df = (

    spark.table(bronze_target)

    .filter(

        (col("updated_at") > lit(last_watermark)) &

        (col("updated_at") <= lit(upper_watermark))

    )

)

stored_count = stored_incremental_df.count()

if incremental_count != stored_count:

    raise RuntimeError(
        "Incremental reconciliation failed"
    )

print("Source Incremental Count:", incremental_count)

print("Bronze Incremental Count:", stored_count)

print("Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 22.18 – Verify operation-wise counts

# COMMAND ----------

display(

    final_incremental_df

    .groupBy("_operation_type")

    .count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Watermark update strategy

# COMMAND ----------

# MAGIC %md
# MAGIC 14. Final output verification
# MAGIC Output 1 – Verify Bronze incremental records

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     region,
# MAGIC     updated_at,
# MAGIC     _operation_type,
# MAGIC     _load_type,
# MAGIC     _batch_id
# MAGIC
# MAGIC FROM insurance_dev.bronze.customer_incremental_raw
# MAGIC
# MAGIC ORDER BY updated_at DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 2 – Verify control table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.watermark_control
# MAGIC
# MAGIC WHERE dataset_name = 'customer';

# COMMAND ----------

# MAGIC %md
# MAGIC Output 3 – Final execution summary