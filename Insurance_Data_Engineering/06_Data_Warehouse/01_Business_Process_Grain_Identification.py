# Databricks notebook source
# MAGIC %md
# MAGIC Step 33.1 – Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime, timezone

import uuid

run_id = str(uuid.uuid4())

# COMMAND ----------

# MAGIC %md
# MAGIC Step 33.2 – Create sample policy data

# COMMAND ----------

policy_data = [

    ("P101", "C101", 12000),

    ("P102", "C102", 24000)

]

policy_df = spark.createDataFrame(

    policy_data,

    """
    policy_id STRING,
    customer_id STRING,
    annual_premium LONG
    """

)

policy_df = (

    policy_df

    .withColumn(
        "annual_premium",
        F.col("annual_premium")
        .cast("decimal(18,2)")
    )

    .withColumn(
        "currency",
        F.lit("SGD")
    )

)

display(policy_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 33.3 – Create sample payment data

# COMMAND ----------

payment_data = [

    ("PAY001", "P101", "2026-01-01", 1000),

    ("PAY002", "P101", "2026-02-01", 1000),

    ("PAY003", "P101", "2026-03-01", 1000),

    ("PAY004", "P102", "2026-01-01", 2000),

    ("PAY005", "P102", "2026-02-01", 2000)

]

payment_df = spark.createDataFrame(

    payment_data,

    """
    payment_id STRING,
    policy_id STRING,
    payment_date STRING,
    paid_amount LONG
    """

)

payment_df = (

    payment_df

    .withColumn(
        "payment_date",
        F.to_date("payment_date")
    )

    .withColumn(
        "paid_amount",
        F.col("paid_amount")
        .cast("decimal(18,2)")
    )

    .withColumn(
        "currency",
        F.lit("SGD")
    )

)

display(payment_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Identify incorrect grain
# MAGIC Step 33.4 – Join policy and payment data

# COMMAND ----------

incorrect_df = (

    policy_df

    .join(

        payment_df,

        on=["policy_id", "currency"],

        how="inner"

    )

)

display(incorrect_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 33.5 – Calculate business measurements

# COMMAND ----------

display(

    incorrect_df.agg(

        F.count("*")
        .alias("total_records"),

        F.sum("annual_premium")
        .alias("total_annual_premium"),

        F.sum("paid_amount")
        .alias("total_paid_amount")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Implement reusable Grain Validation Framework
# MAGIC Step 33.6 – Create grain validation function

# COMMAND ----------

def validate_grain(df, grain_columns):

    missing_columns = [

        column

        for column in grain_columns

        if column not in df.columns

    ]

    if missing_columns:

        raise RuntimeError(
            f"Missing grain columns: {missing_columns}"
        )

    # Validate NULL and blank grain keys

    invalid_condition = F.lit(False)

    for column in grain_columns:

        invalid_condition = (

            invalid_condition

            | F.col(column).isNull()

            | (
                F.trim(
                    F.col(column).cast("string")
                ) == ""
            )

        )

    invalid_count = (

        df.filter(invalid_condition)

        .count()

    )

    # Validate duplicate grain

    duplicate_df = (

        df.groupBy(*grain_columns)

        .count()

        .filter(F.col("count") > 1)

    )

    duplicate_count = duplicate_df.count()

    if invalid_count > 0 or duplicate_count > 0:

        raise RuntimeError(

            f"Grain validation failed. "

            f"Invalid keys: {invalid_count}, "

            f"Duplicate groups: {duplicate_count}"

        )

    print(

        f"Grain Validation SUCCESS: "

        f"{grain_columns}"

    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 33.7 – Validate policy grain

# COMMAND ----------

validate_grain(

    policy_df,

    ["policy_id"]

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 33.8 – Validate payment grain

# COMMAND ----------

validate_grain(

    payment_df,

    ["payment_id"]

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 33.9 – Test incorrect grain

# COMMAND ----------

try:

    validate_grain(
        incorrect_df,
        ["policy_id"]
    )

except RuntimeError as e:

    print("Expected grain validation failure:")
    print(str(e))

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Create Business Process Configuration
# MAGIC Step 33.10 – Create metadata table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.fact_grain_config
# MAGIC (
# MAGIC     business_process STRING,
# MAGIC     fact_table STRING,
# MAGIC     grain_description STRING,
# MAGIC     grain_columns ARRAY<STRING>,
# MAGIC     fact_type STRING,
# MAGIC     is_active BOOLEAN
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 33.11 – Register Fact Table configurations

# COMMAND ----------

grain_config = [

    (
        "POLICY_MANAGEMENT",
        "fact_policy",
        "One row per policy",
        ["policy_id"],
        "CURRENT_STATE",
        True
    ),

    (
        "PREMIUM_COLLECTION",
        "fact_premium_payment",
        "One row per payment transaction",
        ["payment_id"],
        "TRANSACTION",
        True
    ),

    (
        "CLAIMS_MANAGEMENT",
        "fact_claim",
        "One row per claim lifecycle",
        ["claim_id"],
        "ACCUMULATING_SNAPSHOT",
        True
    ),

    (
        "TELECALLER_ACTIVITY",
        "fact_telecaller_activity",
        "One row per call activity",
        ["activity_id"],
        "TRANSACTION",
        True
    ),

    (
        "POLICY_DAILY_SNAPSHOT",
        "fact_policy_daily_snapshot",
        "One row per policy per day",
        ["policy_id", "snapshot_date"],
        "PERIODIC_SNAPSHOT",
        True
    )

]

config_df = spark.createDataFrame(

    grain_config,

    spark.table(

        "insurance_dev.operations.fact_grain_config"

    ).schema

)

config_df.createOrReplaceTempView(
    "fact_grain_config_staging"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.operations.fact_grain_config t
# MAGIC
# MAGIC USING fact_grain_config_staging s
# MAGIC
# MAGIC ON t.fact_table = s.fact_table
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 33.12 – Dynamic grain validation

# COMMAND ----------

def validate_fact_table(df, fact_table_name):

    config = (

        spark.table(

            "insurance_dev.operations.fact_grain_config"

        )

        .filter(

            (F.col("fact_table") == fact_table_name)

            &

            (F.col("is_active") == True)

        )

        .collect()

    )

    if len(config) != 1:

        raise RuntimeError(
            "Invalid fact grain configuration"
        )

    grain_columns = config[0]["grain_columns"]

    validate_grain(

        df,

        grain_columns

    )

# COMMAND ----------

validate_fact_table(
    policy_df,
    "fact_policy"
)

validate_fact_table(
    payment_df,
    "fact_premium_payment"
)

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Create separate Fact Tables
# MAGIC Step 33.13 – Create policy fact test table

# COMMAND ----------

policy_fact_table = (

    "insurance_dev.mart.fact_policy_grain_test"

)

if not spark.catalog.tableExists(policy_fact_table):

    (

        policy_df.write

        .format("delta")

        .mode("append")

        .saveAsTable(policy_fact_table)

    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 33.14 – Create payment fact test table

# COMMAND ----------

payment_fact_table = (

    "insurance_dev.mart.fact_payment_grain_test"

)

if not spark.catalog.tableExists(payment_fact_table):

    (

        payment_df.write

        .format("delta")

        .mode("append")

        .saveAsTable(payment_fact_table)

    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 33.15 – Validate stored Fact Tables

# COMMAND ----------

validate_fact_table(

    spark.table(policy_fact_table),

    "fact_policy"

)

validate_fact_table(

    spark.table(payment_fact_table),

    "fact_premium_payment"

)

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Generate correct business reporting
# MAGIC Step 33.16 – Aggregate payment data before joining

# COMMAND ----------

payment_summary_df = (

    spark.table(payment_fact_table)

    .groupBy(
        "policy_id",
        "currency"
    )

    .agg(

        F.count("*")
        .alias("total_payments"),

        F.sum("paid_amount")
        .alias("total_paid_amount")

    )

)

display(payment_summary_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 33.17 – Join aggregated data

# COMMAND ----------

correct_report_df = (

    spark.table(policy_fact_table)

    .join(

        payment_summary_df,

        on=["policy_id", "currency"],

        how="left"

    )

    .fillna({

        "total_payments": 0,

        "total_paid_amount": 0

    })

)

display(correct_report_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 33.18 – Calculate correct business KPIs

# COMMAND ----------

display(

    correct_report_df

    .groupBy("currency")

    .agg(

        F.count("*")
        .alias("total_policies"),

        F.sum("annual_premium")
        .alias("total_annual_premium"),

        F.sum("total_payments")
        .alias("total_transactions"),

        F.sum("total_paid_amount")
        .alias("total_premium_collected")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Implement Data Reconciliation
# MAGIC Step 33.19 – Validate policy count and financial amounts

# COMMAND ----------

def reconcile_amount(
    source_df,
    target_df,
    source_amount_column,
    target_amount_column
):

    source_total = (

        source_df

        .groupBy("currency")

        .agg(

            F.sum(source_amount_column)
            .alias("total_amount")

        )

    )

    target_total = (

        target_df

        .groupBy("currency")

        .agg(

            F.sum(target_amount_column)
            .alias("total_amount")

        )

    )

    if (

        source_total.exceptAll(target_total)
        .limit(1).count() > 0

        or

        target_total.exceptAll(source_total)
        .limit(1).count() > 0

    ):

        raise RuntimeError(
            "Financial reconciliation failed"
        )

    print("Financial Reconciliation SUCCESS")

# COMMAND ----------

reconcile_amount(

    policy_df,

    correct_report_df,

    "annual_premium",

    "annual_premium"

)

reconcile_amount(

    payment_df,

    correct_report_df,

    "paid_amount",

    "total_paid_amount"

)

validate_grain(
    correct_report_df,
    ["policy_id"]
)

if policy_df.count() != correct_report_df.count():

    raise RuntimeError(
        "Policy count reconciliation failed"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 14. Implement Grain Validation Audit
# MAGIC Step 33.20 – Create audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.grain_validation_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC     fact_table STRING,
# MAGIC     grain_columns ARRAY<STRING>,
# MAGIC     total_records BIGINT,
# MAGIC     duplicate_groups BIGINT,
# MAGIC     invalid_key_records BIGINT,
# MAGIC     validation_status STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 33.21 – Store validation results

# COMMAND ----------

audit_table = (

    "insurance_dev.operations.grain_validation_audit"

)

audit_data = []

fact_configs = [

    (policy_fact_table, ["policy_id"]),

    (payment_fact_table, ["payment_id"])

]

for table_name, grain_columns in fact_configs:

    df = spark.table(table_name)

    invalid_condition = F.lit(False)

    for column in grain_columns:

        invalid_condition = (

            invalid_condition

            | F.col(column).isNull()

            | (
                F.trim(
                    F.col(column).cast("string")
                ) == ""
            )

        )

    invalid_count = (

        df.filter(invalid_condition)

        .count()

    )

    duplicate_count = (

        df.groupBy(*grain_columns)

        .count()

        .filter(F.col("count") > 1)

        .count()

    )

    status = (

        "SUCCESS"

        if duplicate_count == 0
        and invalid_count == 0

        else "FAILED"

    )

    audit_data.append(

        (

            run_id,

            table_name,

            grain_columns,

            df.count(),

            duplicate_count,

            invalid_count,

            status,

            datetime.now(timezone.utc)

        )

    )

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

if any(row[6] == "FAILED" for row in audit_data):

    raise RuntimeError("Fact grain validation failed")