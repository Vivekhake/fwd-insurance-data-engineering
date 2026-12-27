# Databricks notebook source
# MAGIC %md
# MAGIC 40.8 Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timezone
import uuid

run_id = str(uuid.uuid4())

# COMMAND ----------

# MAGIC %md
# MAGIC 40.9 Define configurations

# COMMAND ----------

source_table = "insurance_dev.bronze.premium_details_raw"

silver_table = "insurance_dev.silver.premium_payment_cleaned"

policy_table = "insurance_dev.silver.policy_transformed"

customer_table = "insurance_dev.mart.dim_customer"

product_table = "insurance_dev.mart.dim_product"

agent_table = "insurance_dev.mart.dim_agent"

date_table = "insurance_dev.mart.dim_date"

target_table = "insurance_dev.mart.fact_premium_payment"

quarantine_table = (
    "insurance_dev.quarantine.premium_payment_fact_rejected"
)

audit_table = (
    "insurance_dev.operations.premium_payment_fact_audit"
)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.10 Read premium payment source

# COMMAND ----------

payment_raw_df = spark.table(source_table)

display(payment_raw_df)

payment_raw_df.printSchema()

# COMMAND ----------

print("Bronze records:", payment_raw_df.count())

# COMMAND ----------

payment_raw_df = spark.table(
    "insurance_dev.bronze.premium_details_raw"
)

payment_raw_df.printSchema()

# COMMAND ----------

payment_raw_df = (
    payment_raw_df
    .withColumnRenamed("amount", "payment_amount")
    .withColumnRenamed("status", "payment_status")
)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.11 Validate source columns

# COMMAND ----------

from pyspark.sql import functions as F

payment_raw_df = spark.table(
    "insurance_dev.bronze.premium_details_raw"
)

# Rename source column
payment_raw_df = payment_raw_df.withColumnRenamed(
    "amount",
    "payment_amount"
)

# Handle unavailable payment status
if "payment_status" not in payment_raw_df.columns:

    payment_raw_df = payment_raw_df.withColumn(
        "payment_status",
        F.lit("UNKNOWN")
    )

required_columns = [
    "payment_id",
    "policy_id",
    "schedule_id",
    "payment_date",
    "payment_amount",
    "payment_status",
    "currency",
    "updated_at",
    "_ingestion_timestamp"
]

missing_columns = [
    c for c in required_columns
    if c not in payment_raw_df.columns
]

if missing_columns:

    raise RuntimeError(
        f"Missing source columns: {missing_columns}"
    )

print("Source schema validation successful")

# COMMAND ----------

# Example schema mapping, only if required

payment_raw_df = payment_raw_df.withColumnRenamed(
    "amount",
    "payment_amount"
)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.12 Clean and standardize payment data

# COMMAND ----------

payment_cleaned_df = payment_raw_df.select(

    F.trim("payment_id").alias("payment_id"),

    F.trim("policy_id").alias("policy_id"),

    F.trim("schedule_id").alias("schedule_id"),

    F.trim(
        F.col("schedule_id").cast("string")
    ).alias("schedule_id"),

    F.expr(
        "try_cast(payment_date AS DATE)"
    ).alias("payment_date"),

    F.expr(
        "try_cast(payment_amount AS DECIMAL(18,2))"
    ).alias("payment_amount"),

    F.upper(
        F.trim("payment_status")
    ).alias("payment_status"),

    F.upper(
        F.trim("currency")
    ).alias("currency"),

    F.expr(
        "try_cast(updated_at AS TIMESTAMP)"
    ).alias("updated_at"),

    "_ingestion_timestamp"

)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.13 Standardize payment status

# COMMAND ----------

payment_cleaned_df = payment_cleaned_df.withColumn(

    "payment_status",

    F.when(

        F.col("payment_status").isin(
            "SUCCESS", "SUCCESSFUL"
        ),

        "SUCCESS"

    ).when(

        F.col("payment_status").isin(
            "FAILED", "FAILURE"
        ),

        "FAILED"

    ).otherwise(

        F.col("payment_status")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.14 Validate mandatory transaction identifiers

# COMMAND ----------

# MAGIC %md
# MAGIC 40.14 Validate mandatory transaction identifiers

# COMMAND ----------

invalid_keys = payment_cleaned_df.filter(

    F.col("payment_id").isNull()

    |

    (F.trim("payment_id") == "")

    |

    F.col("updated_at").isNull()

)

if invalid_keys.count() > 0:

    display(invalid_keys)

    raise RuntimeError(
        "Invalid payment identifiers or ordering timestamps"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 40.15 Remove duplicate payment transactions

# COMMAND ----------

# MAGIC %md
# MAGIC Remove exact duplicates:

# COMMAND ----------

payment_cleaned_df = payment_cleaned_df.distinct()

# COMMAND ----------

# MAGIC %md
# MAGIC Check conflicting records:

# COMMAND ----------

conflicts = (

    payment_cleaned_df

    .groupBy(
        "payment_id",
        "updated_at",
        "_ingestion_timestamp"
    )

    .count()

    .filter(F.col("count") > 1)

)

if conflicts.count() > 0:

    raise RuntimeError(
        "Conflicting payment versions found"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Apply window function:

# COMMAND ----------

payment_window = (

    Window.partitionBy("payment_id")

    .orderBy(

        F.col("updated_at").desc_nulls_last(),

        F.col("_ingestion_timestamp").desc_nulls_last()

    )

)

payment_latest_df = (

    payment_cleaned_df

    .withColumn(
        "rn",
        F.row_number().over(payment_window)
    )

    .filter(F.col("rn") == 1)

    .drop("rn")

)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.16 Implement data quality rules

# COMMAND ----------

allowed_statuses = [

    "SUCCESS",
    "FAILED",
    "PENDING",
    "REFUNDED",
    "UNKNOWN"

]

payment_validated_df = payment_latest_df.withColumn(

    "_dq_errors",

    F.array(

        F.when(

            F.col("policy_id").isNull() |
            (F.trim("policy_id") == ""),

            F.lit("INVALID_POLICY_ID")

        ),

        F.when(

            F.col("payment_date").isNull(),

            F.lit("INVALID_PAYMENT_DATE")

        ),

        F.when(

            F.col("payment_amount").isNull() |
            (F.col("payment_amount") < 0),

            F.lit("INVALID_PAYMENT_AMOUNT")

        ),

        F.when(

            F.col("payment_status").isNull() |
            (~F.col("payment_status").isin(allowed_statuses)),

            F.lit("INVALID_PAYMENT_STATUS")

        ),

        F.when(

            F.col("currency").isNull() |
            (~F.col("currency").rlike("^[A-Z]{3}$")),

            F.lit("INVALID_CURRENCY")

        )

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Remove NULL elements:

# COMMAND ----------

payment_validated_df = payment_validated_df.withColumn(

    "_dq_errors",

    F.expr(
        "filter(_dq_errors, x -> x IS NOT NULL)"
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.17 Separate valid and invalid records

# COMMAND ----------

payment_valid_df = payment_validated_df.filter(

    F.size("_dq_errors") == 0

)

payment_rejected_df = payment_validated_df.filter(

    F.size("_dq_errors") > 0

)

# COMMAND ----------

source_count = payment_latest_df.count()

dq_valid_count = payment_valid_df.count()

dq_rejected_count = payment_rejected_df.count()

assert source_count == (
    dq_valid_count + dq_rejected_count
)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.18 Write cleaned records into Silver

# COMMAND ----------

(
    payment_valid_df

    .drop("_dq_errors")

    .write

    .option("overwriteSchema", "true")

    .format("delta")

    .mode("overwrite")

    .saveAsTable(silver_table)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify:

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.silver.premium_payment_cleaned;

# COMMAND ----------

# MAGIC %md
# MAGIC Part B – Dimension lookups
# MAGIC 40.19 Understand payment-to-policy relationships

# COMMAND ----------

# MAGIC %md
# MAGIC 40.20 Read required tables

# COMMAND ----------

payment_df = spark.table(silver_table)

policy_df = spark.table(policy_table)

customer_df = spark.table(customer_table)

product_df = spark.table(product_table)

agent_df = spark.table(agent_table)

date_df = spark.table(date_table)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.21 Prepare Policy lookup

# COMMAND ----------

policy_lookup = policy_df.select(

    "policy_id",
    "customer_id",
    "product_id",
    "agent_id"

).distinct()

# COMMAND ----------

# MAGIC %md
# MAGIC Create reusable uniqueness validation:

# COMMAND ----------

def validate_unique_key(df, key):

    invalid = df.filter(

        F.col(key).isNull()

        |

        (F.trim(F.col(key).cast("string")) == "")

    ).count()

    duplicates = (

        df.groupBy(key)

        .count()

        .filter(F.col("count") > 1)

        .count()

    )

    if invalid > 0 or duplicates > 0:

        raise RuntimeError(
            f"Key validation failed: {key}"
        )

# COMMAND ----------

validate_unique_key(
    policy_lookup,
    "policy_id"
)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.22 Join payments with Policy data

# COMMAND ----------

payment_policy_df = payment_df.join(

    policy_lookup,

    "policy_id",

    "left"

)

# COMMAND ----------

assert payment_policy_df.count() == payment_df.count()

# COMMAND ----------

# MAGIC %md
# MAGIC 40.23 Implement historical dimension lookup

# COMMAND ----------

def historical_lookup(

    source_df,
    dimension_df,
    business_key,
    surrogate_key,
    event_date

):

    f = source_df.alias("f")

    d = dimension_df.select(

        business_key,
        surrogate_key,
        "effective_start_date",
        "effective_end_date"

    ).alias("d")

    condition = (

        (
            F.col(f"f.{business_key}") ==
            F.col(f"d.{business_key}")
        )

        &

        (
            F.col(f"f.{event_date}").cast("timestamp") >=
            F.col("d.effective_start_date")
        )

        &

        (
            (
                F.col(f"f.{event_date}").cast("timestamp") <
                F.col("d.effective_end_date")
            )

            |

            F.col("d.effective_end_date").isNull()
        )

    )

    return f.join(

        d,
        condition,
        "left"

    ).select(

        "f.*",

        F.col(f"d.{surrogate_key}")
         .alias(surrogate_key)

    )

# COMMAND ----------

# MAGIC %md
# MAGIC 40.24 Customer Dimension lookup

# COMMAND ----------

payment_customer_df = historical_lookup(

    payment_policy_df,

    customer_df,

    "customer_id",

    "customer_sk",

    "payment_date"

)

# COMMAND ----------

assert payment_customer_df.count() == dq_valid_count

validate_unique_key(
    payment_customer_df,
    "payment_id"
)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.25 Product Dimension lookup

# COMMAND ----------

product_lookup = product_df.select(

    "product_id",

    "product_sk"

)

validate_unique_key(
    product_lookup,
    "product_id"
)

# COMMAND ----------

payment_product_df = payment_customer_df.join(

    F.broadcast(product_lookup),

    "product_id",

    "left"

)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.26 Agent Dimension lookup

# COMMAND ----------

payment_agent_df = historical_lookup(

    payment_product_df,

    agent_df,

    "agent_id",

    "agent_sk",

    "payment_date"

)

# COMMAND ----------

assert payment_agent_df.count() == dq_valid_count

validate_unique_key(
    payment_agent_df,
    "payment_id"
)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.27 Date Dimension lookup

# COMMAND ----------

validate_unique_key(
    date_df,
    "full_date"
)

date_lookup = date_df.select(

    F.col("full_date").alias("payment_date"),

    F.col("date_sk").alias("payment_date_sk")

)

# COMMAND ----------

payment_enriched_df = payment_agent_df.join(

    F.broadcast(date_lookup),

    "payment_date",

    "left"

)

# COMMAND ----------

assert payment_enriched_df.count() == dq_valid_count

validate_unique_key(
    payment_enriched_df,
    "payment_id"
)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.28 Handle missing dimension references

# COMMAND ----------

payment_enriched_df = payment_enriched_df.withColumn(

    "_dq_errors",

    F.array(

        F.when(

            F.col("customer_sk").isNull(),

            F.lit("CUSTOMER_DIMENSION_NOT_FOUND")

        ),

        F.when(

            F.col("product_sk").isNull(),

            F.lit("PRODUCT_DIMENSION_NOT_FOUND")

        ),

        F.when(

            F.col("agent_sk").isNull(),

            F.lit("AGENT_DIMENSION_NOT_FOUND")

        ),

        F.when(

            F.col("payment_date_sk").isNull(),

            F.lit("PAYMENT_DATE_NOT_FOUND")

        )

    )

)

# COMMAND ----------

payment_enriched_df = payment_enriched_df.withColumn(

    "_dq_errors",

    F.expr(
        "filter(_dq_errors, x -> x IS NOT NULL)"
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Separate records:

# COMMAND ----------

fact_valid_df = payment_enriched_df.filter(

    F.size("_dq_errors") == 0

)

dimension_rejected_df = payment_enriched_df.filter(

    F.size("_dq_errors") > 0

)

# COMMAND ----------

# MAGIC %md
# MAGIC Combine all rejected records:

# COMMAND ----------

all_rejected_df = payment_rejected_df.unionByName(

    dimension_rejected_df,

    allowMissingColumns=True

)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.29 Write rejected records into Quarantine

# COMMAND ----------

all_rejected_df = (

    all_rejected_df

    .withColumn(
        "_quarantine_status",
        F.lit("PENDING")
    )

    .withColumn(
        "_run_id",
        F.lit(run_id)
    )

    .withColumn(
        "_quarantine_timestamp",
        F.current_timestamp()
    )

)

# COMMAND ----------

(
    all_rejected_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(quarantine_table)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify:

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     payment_id,
# MAGIC     policy_id,
# MAGIC     _dq_errors
# MAGIC FROM insurance_dev.quarantine.premium_payment_fact_rejected;

# COMMAND ----------

# MAGIC %md
# MAGIC Part C – Business transformations
# MAGIC 40.30 Derive financial measures

# COMMAND ----------

fact_payment_df = (

    fact_valid_df

    .withColumn(

        "successful_amount",

        F.when(

            F.col("payment_status") == "SUCCESS",

            F.col("payment_amount")

        ).otherwise(0).cast("decimal(18,2)")

    )

    .withColumn(

        "failed_amount",

        F.when(

            F.col("payment_status") == "FAILED",

            F.col("payment_amount")

        ).otherwise(0).cast("decimal(18,2)")

    )

    .withColumn(

        "pending_amount",

        F.when(

            F.col("payment_status") == "PENDING",

            F.col("payment_amount")

        ).otherwise(0).cast("decimal(18,2)")

    )

    .withColumn(

        "refunded_amount",

        F.when(
            F.col("payment_status") == "REFUNDED",
            F.col("payment_amount")
        ).otherwise(0).cast("decimal(18,2)")

    )

    .withColumn(

        "unknown_amount",

        F.when(
            F.col("payment_status") == "UNKNOWN",
            F.col("payment_amount")
        ).otherwise(0).cast("decimal(18,2)")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.31 Generate payment indicators

# COMMAND ----------

fact_payment_df = (

    fact_payment_df

    .withColumn(

        "is_successful",

        F.when(

            F.col("payment_status") == "SUCCESS",

            1

        ).otherwise(0)

    )

    .withColumn(

        "is_failed",

        F.when(

            F.col("payment_status") == "FAILED",

            1

        ).otherwise(0)

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.32 Generate payment surrogate key

# COMMAND ----------

fact_payment_df = fact_payment_df.withColumn(

    "payment_sk",

    F.sha2(

        F.concat(

            F.lit("PAYMENT|"),

            F.col("payment_id")

        ),

        256

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.33 Prepare final Fact Table columns

# COMMAND ----------

fact_payment_df = fact_payment_df.select(

    "payment_sk",

    "payment_id",

    "policy_id",

    "schedule_id",

    "customer_sk",

    "product_sk",

    "agent_sk",

    "payment_date_sk",

    "payment_amount",

    "successful_amount",

    "failed_amount",

    "pending_amount",

    "refunded_amount",

    "unknown_amount",

    "payment_status",

    "is_successful",

    "is_failed",

    "currency",

    F.col("updated_at").alias("source_updated_at")

)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.34 Validate financial reconciliation

# COMMAND ----------

invalid_amounts = fact_payment_df.filter(

    (F.col("payment_status") != "UNKNOWN")

    &

    (
        F.col("payment_amount") !=

        (
            F.col("successful_amount")

            +

            F.col("failed_amount")

            +

            F.col("pending_amount")

            +

            F.col("refunded_amount")
        )
    )

)

# COMMAND ----------

if invalid_amounts.count() > 0:

    raise RuntimeError(
        "Payment amount reconciliation failed"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Validate total amounts:

# COMMAND ----------

display(

    fact_payment_df.groupBy("currency").agg(

        F.sum("payment_amount")
         .alias("total_payment_amount"),

        F.sum("successful_amount")
         .alias("successful_amount"),

        F.sum("failed_amount")
         .alias("failed_amount"),

        F.sum("pending_amount")
         .alias("pending_amount"),

        F.sum("refunded_amount")
         .alias("refunded_amount")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.35 Generate record hash

# COMMAND ----------

tracked_columns = [

    c for c in fact_payment_df.columns

    if c not in ["payment_id", "payment_sk"]

]

fact_payment_df = fact_payment_df.withColumn(

    "record_hash",

    F.sha2(

        F.to_json(

            F.struct(
                *[F.col(c) for c in tracked_columns]
            ),

            {"ignoreNullFields": "false"}

        ),

        256

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Part D – Fact Table implementation
# MAGIC 40.36 Create Premium Payment Fact Table

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.mart.fact_premium_payment
# MAGIC (
# MAGIC
# MAGIC     payment_sk STRING NOT NULL,
# MAGIC
# MAGIC     payment_id STRING NOT NULL,
# MAGIC
# MAGIC     policy_id STRING NOT NULL,
# MAGIC
# MAGIC     schedule_id STRING,
# MAGIC
# MAGIC     customer_sk STRING NOT NULL,
# MAGIC
# MAGIC     product_sk STRING NOT NULL,
# MAGIC
# MAGIC     agent_sk STRING NOT NULL,
# MAGIC
# MAGIC     payment_date_sk INT NOT NULL,
# MAGIC
# MAGIC     payment_amount DECIMAL(18,2),
# MAGIC
# MAGIC     successful_amount DECIMAL(18,2),
# MAGIC
# MAGIC     failed_amount DECIMAL(18,2),
# MAGIC
# MAGIC     pending_amount DECIMAL(18,2),
# MAGIC
# MAGIC     refunded_amount DECIMAL(18,2),
# MAGIC
# MAGIC     unknown_amount DECIMAL(18,2),
# MAGIC
# MAGIC     payment_status STRING,
# MAGIC
# MAGIC     is_successful INT,
# MAGIC
# MAGIC     is_failed INT,
# MAGIC
# MAGIC     currency STRING,
# MAGIC
# MAGIC     source_updated_at TIMESTAMP,
# MAGIC
# MAGIC     record_hash STRING,
# MAGIC
# MAGIC     created_at TIMESTAMP,
# MAGIC
# MAGIC     updated_at TIMESTAMP
# MAGIC
# MAGIC )
# MAGIC
# MAGIC USING DELTA;

# COMMAND ----------

# DBTITLE 1,40.37 Add schedule_id to existing fact table
# MAGIC %md
# MAGIC 40.37 Add schedule_id to existing fact table

# COMMAND ----------

# DBTITLE 1,Add schedule_id to existing fact table (guarded ALTER)
target_columns = (

    spark.table(target_table).columns
)

if "schedule_id" not in target_columns:

    spark.sql(f"""

        ALTER TABLE {target_table}

        ADD COLUMN schedule_id STRING

    """)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.38 Validate target grain

# COMMAND ----------

target_df = spark.table(target_table)

validate_unique_key(
    target_df,
    "payment_id"
)

validate_unique_key(
    target_df,
    "payment_sk"
)

validate_unique_key(
    fact_payment_df,
    "payment_id"
)

target_count_before = target_df.count()

# COMMAND ----------

# MAGIC %md
# MAGIC 40.39 Identify new payment transactions

# COMMAND ----------

new_count = (

    fact_payment_df

    .join(

        target_df.select("payment_id"),

        "payment_id",

        "left_anti"

    )

    .count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.40 Validate stale payment updates

# COMMAND ----------

stale_df = (

    fact_payment_df.alias("s")

    .join(

        target_df.alias("t"),

        "payment_id",

        "inner"

    )

    .filter(

        F.col("s.source_updated_at") <
        F.col("t.source_updated_at")

    )

)

if stale_df.count() > 0:

    raise RuntimeError(
        "Older payment versions detected"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 40.41 Create staging view

# COMMAND ----------

fact_payment_df.createOrReplaceTempView(

    "premium_payment_staging"

)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.42 Implement dynamic Delta MERGE

# COMMAND ----------

update_columns = [

    c for c in fact_payment_df.columns

    if c not in ["payment_sk", "payment_id"]

]

update_expression = ", ".join(

    [f"t.{c} = s.{c}" for c in update_columns]

)

insert_columns = ", ".join(

    fact_payment_df.columns +
    ["created_at", "updated_at"]

)

insert_values = ", ".join(

    [f"s.{c}" for c in fact_payment_df.columns]

    +

    ["current_timestamp()", "current_timestamp()"]

)

# COMMAND ----------

# MAGIC %md
# MAGIC Execute

# COMMAND ----------

spark.sql(f"""

    MERGE INTO {target_table} AS t

    USING premium_payment_staging AS s

    ON t.payment_id = s.payment_id

    WHEN MATCHED

    AND NOT (t.record_hash <=> s.record_hash)

    AND s.source_updated_at >= t.source_updated_at

    THEN UPDATE SET

        {update_expression},

        t.updated_at = current_timestamp()

    WHEN NOT MATCHED

    THEN INSERT ({insert_columns})

    VALUES ({insert_values})

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Part E – Post-load validation
# MAGIC 40.44 Validate target record count

# COMMAND ----------

target_final_df = spark.table(target_table)

target_count_after = target_final_df.count()

assert target_count_after == (

    target_count_before + new_count

)

print("Target count validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC 40.45 Validate duplicate payments

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     payment_id,
# MAGIC     COUNT(*) AS total
# MAGIC FROM insurance_dev.mart.fact_premium_payment
# MAGIC GROUP BY payment_id
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# MAGIC %md
# MAGIC 40.46 Validate foreign key integrity

# COMMAND ----------

foreign_key_config = [

    ("customer_sk", customer_df, "customer_sk"),

    ("product_sk", product_df, "product_sk"),

    ("agent_sk", agent_df, "agent_sk"),

    ("payment_date_sk", date_df, "date_sk")

]

# COMMAND ----------

for fact_key, dimension_df, dimension_key in foreign_key_config:

    lookup_df = dimension_df.select(

        F.col(dimension_key).alias(fact_key)

    ).distinct()

    invalid_count = target_final_df.join(

        lookup_df,

        fact_key,

        "left_anti"

    ).count()

    if invalid_count > 0:

        raise RuntimeError(
            f"Invalid foreign key: {fact_key}"
        )

    print(f"Validated: {fact_key}")

# COMMAND ----------

# MAGIC %md
# MAGIC 40.47 Perform source-to-target reconciliation

# COMMAND ----------

check_columns = fact_payment_df.columns

target_batch_df = (

    target_final_df

    .join(

        fact_payment_df.select("payment_id"),

        "payment_id",

        "left_semi"

    )

    .select(*check_columns)

)

# COMMAND ----------

difference_count = (

    fact_payment_df.exceptAll(target_batch_df).count()

    +

    target_batch_df.exceptAll(fact_payment_df).count()

)

if difference_count > 0:

    raise RuntimeError(
        "Payment fact reconciliation failed"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 40.48 Validate valid and rejected records

# COMMAND ----------

valid_count = fact_payment_df.count()

rejected_count = all_rejected_df.count()

assert source_count == valid_count + rejected_count

# COMMAND ----------

# MAGIC %md
# MAGIC Part F – Business KPI reporting
# MAGIC 40.49 Total premium collection

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     currency,
# MAGIC
# MAGIC     SUM(successful_amount) AS total_collection
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_premium_payment
# MAGIC
# MAGIC GROUP BY currency;

# COMMAND ----------

# MAGIC %md
# MAGIC 40.50 Monthly premium collection

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     d.year,
# MAGIC
# MAGIC     d.month_number,
# MAGIC
# MAGIC     d.month_name,
# MAGIC
# MAGIC     p.currency,
# MAGIC
# MAGIC     SUM(p.successful_amount) AS total_collection
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_premium_payment p
# MAGIC
# MAGIC INNER JOIN insurance_dev.mart.dim_date d
# MAGIC
# MAGIC     ON p.payment_date_sk = d.date_sk
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     d.year,
# MAGIC
# MAGIC     d.month_number,
# MAGIC
# MAGIC     d.month_name,
# MAGIC
# MAGIC     p.currency
# MAGIC
# MAGIC ORDER BY
# MAGIC
# MAGIC     d.year,
# MAGIC
# MAGIC     d.month_number;

# COMMAND ----------

# MAGIC %md
# MAGIC 40.51 Customer-wise premium collection

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     c.customer_id,
# MAGIC
# MAGIC     c.customer_name,
# MAGIC
# MAGIC     p.currency,
# MAGIC
# MAGIC     COUNT(*) AS total_transactions,
# MAGIC
# MAGIC     SUM(p.successful_amount) AS total_collection
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_premium_payment p
# MAGIC
# MAGIC INNER JOIN insurance_dev.mart.dim_customer c
# MAGIC
# MAGIC     ON p.customer_sk = c.customer_sk
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     c.customer_id,
# MAGIC
# MAGIC     c.customer_name,
# MAGIC
# MAGIC     p.currency
# MAGIC
# MAGIC ORDER BY total_collection DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC 40.52 Agent-wise premium collection

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     a.agent_id,
# MAGIC
# MAGIC     a.agent_name,
# MAGIC
# MAGIC     a.branch,
# MAGIC
# MAGIC     p.currency,
# MAGIC
# MAGIC     SUM(p.successful_amount) AS total_collection
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_premium_payment p
# MAGIC
# MAGIC INNER JOIN insurance_dev.mart.dim_agent a
# MAGIC
# MAGIC     ON p.agent_sk = a.agent_sk
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     a.agent_id,
# MAGIC
# MAGIC     a.agent_name,
# MAGIC
# MAGIC     a.branch,
# MAGIC
# MAGIC     p.currency;

# COMMAND ----------

# MAGIC %md
# MAGIC 40.53 Calculate payment success rate

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     COUNT(*) AS total_transactions,
# MAGIC
# MAGIC     SUM(is_successful) AS successful_transactions,
# MAGIC
# MAGIC     SUM(is_failed) AS failed_transactions,
# MAGIC
# MAGIC     ROUND(
# MAGIC
# MAGIC         SUM(is_successful) * 100.0 /
# MAGIC
# MAGIC         NULLIF(COUNT(*), 0),
# MAGIC
# MAGIC         2
# MAGIC
# MAGIC     ) AS success_rate
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_premium_payment;

# COMMAND ----------

# MAGIC %md
# MAGIC 40.54 Failed payment analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     policy_id,
# MAGIC
# MAGIC     currency,
# MAGIC
# MAGIC     COUNT(*) AS failed_transactions,
# MAGIC
# MAGIC     SUM(failed_amount) AS total_failed_amount
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_premium_payment
# MAGIC
# MAGIC WHERE payment_status = 'FAILED'
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     policy_id,
# MAGIC
# MAGIC     currency
# MAGIC
# MAGIC ORDER BY total_failed_amount DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC 40.55 Policy-wise premium collection

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     policy_id,
# MAGIC
# MAGIC     currency,
# MAGIC
# MAGIC     COUNT(*) AS total_transactions,
# MAGIC
# MAGIC     SUM(successful_amount) AS total_collected,
# MAGIC
# MAGIC     SUM(failed_amount) AS total_failed,
# MAGIC
# MAGIC     SUM(pending_amount) AS total_pending
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_premium_payment
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     policy_id,
# MAGIC
# MAGIC     currency;

# COMMAND ----------

# MAGIC %md
# MAGIC Part G – Audit and monitoring
# MAGIC 40.56 Create audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.premium_payment_fact_audit
# MAGIC (
# MAGIC
# MAGIC     run_id STRING,
# MAGIC
# MAGIC     source_count BIGINT,
# MAGIC
# MAGIC     valid_count BIGINT,
# MAGIC
# MAGIC     rejected_count BIGINT,
# MAGIC
# MAGIC     target_count_before BIGINT,
# MAGIC
# MAGIC     inserted_count BIGINT,
# MAGIC
# MAGIC     target_count_after BIGINT,
# MAGIC
# MAGIC     processing_status STRING,
# MAGIC
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC
# MAGIC )
# MAGIC
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC 40.57 Write audit records

# COMMAND ----------

audit_data = [

    (

        run_id,

        source_count,

        valid_count,

        rejected_count,

        target_count_before,

        new_count,

        target_count_after,

        "SUCCESS" if rejected_count == 0
        else "SUCCESS_WITH_REJECTIONS",

        datetime.now(timezone.utc)

    )

]

audit_df = spark.createDataFrame(

    audit_data,

    schema=spark.table(audit_table).schema

)

# COMMAND ----------

(
    audit_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(audit_table)
)

# COMMAND ----------

# MAGIC %md
# MAGIC 40.58 Verify audit output

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.operations.premium_payment_fact_audit
# MAGIC ORDER BY execution_timestamp DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC 40.59 Test idempotency

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY
# MAGIC insurance_dev.mart.fact_premium_payment;