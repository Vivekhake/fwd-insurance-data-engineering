# Databricks notebook source
# MAGIC %md
# MAGIC Step 48.5 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timezone
import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.6 – Define centralized configuration

# COMMAND ----------

catalog = "insurance_dev"

schedule_source = (
    f"{catalog}.bronze.policy_payment_schedule_raw"
)

payment_fact = (
    f"{catalog}.mart.fact_premium_payment"
)

policy_fact = f"{catalog}.mart.fact_policy"

dim_customer = f"{catalog}.mart.dim_customer"
dim_agent = f"{catalog}.mart.dim_agent"
dim_product = f"{catalog}.mart.dim_product"
dim_date = f"{catalog}.mart.dim_date"

schedule_silver = (
    f"{catalog}.silver.policy_payment_schedule_cleaned"
)

schedule_fact = (
    f"{catalog}.mart.fact_premium_schedule"
)

outstanding_table = (
    f"{catalog}.gold.premium_outstanding"
)

snapshot_table = (
    f"{catalog}.mart.fact_premium_outstanding_snapshot"
)

audit_table = (
    f"{catalog}.operations.premium_collection_audit"
)

schedule_quarantine = (
    f"{catalog}.quarantine.premium_schedule_rejected"
)

payment_quarantine = (
    f"{catalog}.quarantine.unmatched_payment_records"
)

reporting_date = "2026-12-19"

grace_period_days = 30

run_id = str(uuid.uuid4())

start_time = datetime.now(timezone.utc)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 3 – Source profiling and validation
# MAGIC
# MAGIC
# MAGIC Step 48.7 – Validate source tables

# COMMAND ----------

required_tables = [

    schedule_source,
    payment_fact,
    policy_fact,
    dim_customer,
    dim_agent,
    dim_product,
    dim_date
]

missing_tables = [

    table for table in required_tables

    if not spark.catalog.tableExists(table)
]

if missing_tables:

    raise RuntimeError(
        f"Missing source tables: {missing_tables}"
    )

print("Source validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.8 – Read source datasets

# COMMAND ----------

schedule_raw_df = spark.table(schedule_source)

payment_df = spark.table(payment_fact)

policy_df = spark.table(policy_fact)

customer_df = spark.table(dim_customer)

agent_df = spark.table(dim_agent)

product_df = spark.table(dim_product)

date_df = spark.table(dim_date)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.9 – Profile Payment Schedule

# COMMAND ----------

schedule_raw_df.printSchema()

display(schedule_raw_df.limit(10))

print(
    "Schedule count:",
    schedule_raw_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.10 – Profile Payment Fact

# COMMAND ----------

payment_df.printSchema()

display(payment_df.limit(10))

print(
    "Payment count:",
    payment_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.11 – Create dynamic column mapping

# COMMAND ----------

def map_columns(df, mapping):

    for target, candidates in mapping.items():

        available = next(

            (
                c for c in candidates
                if c in df.columns
            ),

            None
        )

        if available:

            if available != target:

                df = df.withColumnRenamed(
                    available,
                    target
                )

            print(f"{available} -> {target}")

        else:

            print(f"Unavailable: {target}")

    return df

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.12 – Map Payment Schedule columns

# COMMAND ----------

schedule_mapping = {

    "schedule_id": [
        "schedule_id",
        "payment_schedule_id"
    ],

    "policy_id": [
        "policy_id"
    ],

    "due_date": [
        "due_date",
        "payment_due_date"
    ],

    "expected_amount": [
        "expected_amount",
        "due_amount",
        "scheduled_amount",
        "premium_amount",
        "amount"
    ],

    "currency": [
        "currency",
        "currency_code"
    ],

    "updated_at": [
        "updated_at",
        "last_updated_at"
    ]
}

schedule_df = map_columns(

    schedule_raw_df,

    schedule_mapping
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.13 – Validate mandatory columns

# COMMAND ----------

def validate_columns(df, columns, name):

    missing = [

        c for c in columns

        if c not in df.columns
    ]

    if missing:

        raise RuntimeError(

            f"{name}: Missing columns {missing}"
        )

    print(f"Validation successful: {name}")

# COMMAND ----------

validate_columns(

    schedule_df,

    [
        "schedule_id",
        "policy_id",
        "due_date",
        "expected_amount"
    ],

    "Payment Schedule"
)

validate_columns(

    payment_df,

    [
        "payment_id",
        "schedule_id",
        "policy_id",
        "payment_amount",
        "payment_date_sk",
        "currency"
    ],

    "Premium Payment Fact"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 4 – Payment Schedule cleansing
# MAGIC
# MAGIC
# MAGIC Step 48.14 – Standardize data types

# COMMAND ----------

schedule_cleaned_df = (

    schedule_df

    .withColumn(
        "schedule_id",
        F.trim(F.col("schedule_id").cast("string"))
    )

    .withColumn(
        "policy_id",
        F.trim(F.col("policy_id").cast("string"))
    )

    .withColumn(
        "due_date",
        F.expr("try_cast(due_date AS DATE)")
    )

    .withColumn(
        "expected_amount",
        F.expr(
            "try_cast(expected_amount AS DECIMAL(20,2))"
        )
    )
)


# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.15 – Handle missing schedule currency

# COMMAND ----------

policy_lookup = (

    policy_df

    .select(

        F.col("policy_id").cast("string")
        .alias("policy_id"),

        "customer_sk",
        "agent_sk",
        "product_sk",

        F.col("currency")
        .alias("policy_currency")
    )
)

# COMMAND ----------

if (

    policy_lookup.groupBy("policy_id")

    .count()

    .filter("count > 1")

    .count() > 0
):

    raise RuntimeError(
        "Duplicate policy references"
    )

# COMMAND ----------

schedule_cleaned_df = (

    schedule_cleaned_df

    .join(

        policy_lookup,

        "policy_id",

        "left"
    )
)

# COMMAND ----------

allow_policy_currency_fallback = False

if "currency" not in schedule_cleaned_df.columns:

    if not allow_policy_currency_fallback:

        raise RuntimeError(

            "Schedule currency unavailable. "
            "Confirm policy currency inheritance."
        )

    schedule_cleaned_df = (

        schedule_cleaned_df.withColumn(

            "currency",

            F.col("policy_currency")
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.16 – Normalize currency

# COMMAND ----------

schedule_cleaned_df = (

    schedule_cleaned_df

    .withColumn(

        "currency",

        F.upper(F.trim("currency"))
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.17 – Implement data quality rules

# COMMAND ----------

schedule_validated_df = (

    schedule_cleaned_df

    .withColumn(

        "_dq_errors",

        F.concat_ws(

            "|",

            F.when(

                F.col("schedule_id").isNull()

                | (F.col("schedule_id") == ""),

                "INVALID_SCHEDULE_ID"
            ),

            F.when(

                F.col("policy_id").isNull()

                | (F.col("policy_id") == ""),

                "INVALID_POLICY_ID"
            ),

            F.when(

                F.col("due_date").isNull(),

                "INVALID_DUE_DATE"
            ),

            F.when(

                F.col("expected_amount").isNull()

                | (F.col("expected_amount") <= 0),

                "INVALID_EXPECTED_AMOUNT"
            ),

            F.when(

                F.col("currency").isNull()

                | (F.col("currency") == ""),

                "INVALID_CURRENCY"
            ),

            F.when(

                F.col("customer_sk").isNull()

                | F.col("agent_sk").isNull()

                | F.col("product_sk").isNull(),

                "POLICY_REFERENCE_NOT_FOUND"
            ),

            F.when(

                F.col("currency")
                != F.col("policy_currency"),

                "CURRENCY_MISMATCH"
            )
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.18 – Separate valid and rejected records

# COMMAND ----------

schedule_valid_df = (

    schedule_validated_df

    .filter(F.col("_dq_errors") == "")
)

schedule_rejected_df = (

    schedule_validated_df

    .filter(F.col("_dq_errors") != "")
)

print("Valid:", schedule_valid_df.count())

print("Rejected:", schedule_rejected_df.count())

display(schedule_rejected_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.19 – Publish quarantine records

# COMMAND ----------

if schedule_rejected_df.count() > 0:

    (

        schedule_rejected_df

        .withColumn("_run_id", F.lit(run_id))

        .withColumn(
            "_rejected_at",
            F.current_timestamp()
        )

        .write

        .format("delta")

        .mode("append")

        .saveAsTable(schedule_quarantine)
    )

    raise RuntimeError(

        "Invalid schedule records found. "
        "Recover rejected records before "
        "publishing financial reports."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 5 – Deduplication and grain validation
# MAGIC
# MAGIC
# MAGIC Step 48.20 – Remove exact business duplicates

# COMMAND ----------

schedule_business_columns = [

    "schedule_id",
    "policy_id",
    "due_date",
    "expected_amount",
    "currency",
    "customer_sk",
    "agent_sk",
    "product_sk"
]

schedule_latest_df = (

    schedule_valid_df

    .select(*schedule_business_columns)

    .distinct()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.21 – Validate schedule grain

# COMMAND ----------

def validate_grain(df, keys, name):

    invalid = F.lit(False)

    for key in keys:

        invalid = (

            invalid

            | F.col(key).isNull()

            | (
                F.trim(
                    F.col(key).cast("string")
                ) == ""
            )
        )

    invalid_count = df.filter(invalid).count()

    duplicates = (

        df.groupBy(*keys)

        .count()

        .filter("count > 1")
    )

    if invalid_count > 0 or duplicates.count() > 0:

        display(duplicates)

        raise RuntimeError(
            f"Grain validation failed: {name}"
        )

    print(f"Grain validation successful: {name}")

# COMMAND ----------

validate_grain(

    schedule_latest_df,

    ["schedule_id"],

    "Payment Schedule"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.22 – Publish Silver Payment Schedule

# COMMAND ----------

if schedule_latest_df.count() == 0:

    raise RuntimeError("Empty schedule dataset")

(

    schedule_latest_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(schedule_silver)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.23 – Create Premium Schedule Fact

# COMMAND ----------

schedule_fact_df = (

    schedule_latest_df

    .withColumn(

        "schedule_sk",

        F.sha2(

            F.concat(

                F.lit("SCHEDULE|"),

                F.col("schedule_id")
            ),

            256
        )
    )
)

validate_grain(

    schedule_fact_df,

    ["schedule_id"],

    "Premium Schedule Fact"
)

(

    schedule_fact_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(schedule_fact)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 6 – Premium payment preparation
# MAGIC
# MAGIC
# MAGIC Step 48.24 – Standardize payment keys and amounts

# COMMAND ----------

payment_cleaned_df = (

    payment_df

    .withColumn(

        "schedule_id",

        F.trim(F.col("schedule_id").cast("string"))
    )

    .withColumn(

        "policy_id",

        F.trim(F.col("policy_id").cast("string"))
    )

    .withColumn(

        "currency",

        F.upper(F.trim("currency"))
    )

    .withColumn(

        "payment_amount",

        F.expr(
            "try_cast(payment_amount AS DECIMAL(20,2))"
        )
    )
)

validate_grain(

    payment_cleaned_df,

    ["payment_id"],

    "Payment Transactions"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.25 – Validate financial values

# COMMAND ----------

invalid_payments = (

    payment_cleaned_df

    .filter(

        F.col("payment_amount").isNull()

        | (F.col("payment_amount") < 0)

        | F.col("currency").isNull()

        | (F.col("currency") == "")
    )
)

if invalid_payments.count() > 0:

    display(invalid_payments)

    raise RuntimeError(

        "Invalid payment amounts or currencies. "
        "Review refund and reversal rules."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.26 – Enrich payment date

# COMMAND ----------

payment_date_lookup = (

    date_df.select(

        F.col("date_sk").alias("payment_date_sk"),

        F.col("full_date").alias("payment_date")
    )
)

validate_grain(

    payment_date_lookup,

    ["payment_date_sk"],

    "Payment Date Lookup"
)

# COMMAND ----------

payment_history_df = (

    payment_cleaned_df

    .drop("payment_date")

    .join(

        payment_date_lookup,

        "payment_date_sk",

        "left"
    )
)

if payment_history_df.filter(

    F.col("payment_date").isNull()

).count() > 0:

    raise RuntimeError("Missing payment dates")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.27 – Apply reporting date filter

# COMMAND ----------

payment_asof_df = (

    payment_history_df

    .filter(

        F.col("payment_date")

        <= F.to_date(F.lit(reporting_date))
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.28 – Handle missing payment status

# COMMAND ----------

if "payment_status" not in payment_asof_df.columns:

    payment_asof_df = (

        payment_asof_df

        .withColumn(

            "payment_status",

            F.lit("UNKNOWN")
        )
    )

# COMMAND ----------

payment_asof_df = (

    payment_asof_df

    .withColumn(

        "normalized_status",

        F.upper(F.trim("payment_status"))
    )

    .withColumn(

        "normalized_status",

        F.when(

            F.col("normalized_status")

            .isin("SUCCESS", "SUCCESSFUL"),

            "SUCCESS"

        ).when(

            F.col("normalized_status") == "FAILED",

            "FAILED"

        ).when(

            F.col("normalized_status") == "PENDING",

            "PENDING"

        ).when(

            F.col("normalized_status") == "REFUNDED",

            "REFUNDED"

        ).otherwise("UNKNOWN")
    )
)

# COMMAND ----------

display(

    payment_asof_df

    .groupBy("normalized_status")

    .agg(

        F.count("*").alias("transactions"),

        F.sum("payment_amount").alias("amount")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 7 – Payment allocation and aggregation
# MAGIC
# MAGIC
# MAGIC Step 48.29 – Validate payment allocation

# COMMAND ----------

# DBTITLE 1,Step 48.29a – Recover payment schedule linkage
# MAGIC %md
# MAGIC Step 48.29a – Recover payment schedule linkage
# MAGIC
# MAGIC
# MAGIC `fact_premium_payment.schedule_id` is not populated by the upstream load,
# MAGIC so derive it here: match each payment to a distinct schedule installment on
# MAGIC `policy_id`, `currency` and amount. Installments of the same amount within
# MAGIC a policy are paired in payment date / due date order.

# COMMAND ----------

# DBTITLE 1,Step 48.29a – Recover payment schedule linkage (code)
payment_ranked_df = (

    payment_asof_df

    .withColumn(

        "_pay_rank",

        F.row_number().over(

            Window
            .partitionBy(
                "policy_id",
                "currency",
                "payment_amount"
            )
            .orderBy("payment_date", "payment_id")
        )
    )
)

schedule_ranked_df = (

    schedule_fact_df

    .withColumn(

        "_sch_rank",

        F.row_number().over(

            Window
            .partitionBy(
                "policy_id",
                "currency",
                "expected_amount"
            )
            .orderBy("due_date", "schedule_id")
        )
    )
)

schedule_link_df = (

    schedule_ranked_df

    .select(

        F.col("schedule_id")
        .alias("_recovered_schedule_id"),

        F.col("policy_id")
        .alias("_link_policy_id"),

        F.col("currency")
        .alias("_link_currency"),

        F.col("expected_amount")
        .alias("_link_amount"),

        "_sch_rank"
    )
)

payment_asof_df = (

    payment_ranked_df

    .join(

        schedule_link_df,

        (payment_ranked_df.policy_id
         == schedule_link_df._link_policy_id)

        & (payment_ranked_df.currency
           == schedule_link_df._link_currency)

        & (payment_ranked_df.payment_amount
           == schedule_link_df._link_amount)

        & (payment_ranked_df._pay_rank
           == schedule_link_df._sch_rank),

        "left"
    )

    .withColumn(

        "schedule_id",

        F.coalesce(
            "schedule_id",
            "_recovered_schedule_id"
        )
    )

    .drop(

        "_recovered_schedule_id",

        "_link_policy_id",

        "_link_currency",

        "_link_amount",

        "_sch_rank",

        "_pay_rank"
    )
)

recovered_payments = (

    payment_asof_df
    .filter(F.col("schedule_id").isNotNull())
    .count()
)

total_payments = payment_asof_df.count()

print(

    f"Payments linked to a schedule: "

    f"{recovered_payments} / {total_payments}"
)

if recovered_payments < total_payments:

    print(

        "Warning: some payments remain unlinked "

        "and will be quarantined by Step 48.30."
    )

# COMMAND ----------

allocation_lookup = (

    schedule_fact_df.select(

        "schedule_id",

        F.col("policy_id")
        .alias("schedule_policy_id"),

        F.col("currency")
        .alias("schedule_currency")
    )
)

payment_allocated_df = (

    payment_asof_df

    .join(

        allocation_lookup,

        "schedule_id",

        "left"
    )

    .withColumn(

        "_allocation_error",

        F.when(

            F.col("schedule_policy_id").isNull(),

            "SCHEDULE_NOT_FOUND"

        ).when(

            ~F.col("policy_id").eqNullSafe(
                F.col("schedule_policy_id")
            ),

            "POLICY_MISMATCH"

        ).when(

            ~F.col("currency").eqNullSafe(
                F.col("schedule_currency")
            ),

            "CURRENCY_MISMATCH"
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.30 – Quarantine unmatched payments

# COMMAND ----------

unmatched_payment_df = (

    payment_allocated_df

    .filter(F.col("_allocation_error").isNotNull())
)

valid_payment_df = (

    payment_allocated_df

    .filter(F.col("_allocation_error").isNull())
)

if unmatched_payment_df.count() > 0:

    (

        unmatched_payment_df

        .withColumn("_run_id", F.lit(run_id))

        .write

        .format("delta")

        .mode("append")

        .saveAsTable(payment_quarantine)
    )

    raise RuntimeError(

        "Unmatched payments found. "
        "Recover payment allocation."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.31 – Aggregate payments by schedule

# COMMAND ----------

payment_agg_df = (

    valid_payment_df

    .groupBy(

        "schedule_id",

        "currency"
    )

    .agg(

        F.count("*")

        .alias("payment_count"),

        F.sum("payment_amount")

        .alias("recorded_payment_amount"),

        F.sum(

            F.when(

                F.col("normalized_status") == "SUCCESS",

                F.col("payment_amount")

            ).otherwise(0)

        ).alias("verified_success_amount"),

        F.sum(

            F.when(

                F.col("normalized_status") == "UNKNOWN",

                F.col("payment_amount")

            ).otherwise(0)

        ).alias("unknown_payment_amount"),

        F.sum(

            F.when(

                F.col("normalized_status") == "UNKNOWN",

                1

            ).otherwise(0)

        ).alias("unknown_payment_count"),

        F.sum(

            F.when(

                F.col("normalized_status") == "REFUNDED",

                1

            ).otherwise(0)

        ).alias("refund_count"),

        F.max("payment_date")

        .alias("last_recorded_payment_date")
    )
)

validate_grain(

    payment_agg_df,

    ["schedule_id", "currency"],

    "Payment Aggregation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 8 – Outstanding premium calculation
# MAGIC
# MAGIC
# MAGIC Step 48.32 – Join Payment Schedule and Payment Aggregation

# COMMAND ----------

outstanding_df = (

    schedule_fact_df

    .join(

        payment_agg_df,

        ["schedule_id", "currency"],

        "left"
    )
)

assert (

    outstanding_df.count()

    == schedule_fact_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.33 – Handle installments without payments

# COMMAND ----------

outstanding_df = outstanding_df.fillna(

    0,

    subset=[

        "payment_count",

        "recorded_payment_amount",

        "verified_success_amount",

        "unknown_payment_amount",

        "unknown_payment_count",

        "refund_count"
    ]
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.34 – Calculate collection availability

# COMMAND ----------

outstanding_df = (

    outstanding_df

    .withColumn(

        "collection_is_verified",

        (F.col("unknown_payment_count") == 0)

        & (F.col("refund_count") == 0)
    )

    .withColumn(

        "confirmed_collection",

        F.when(

            F.col("collection_is_verified"),

            F.col("verified_success_amount")
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.35 – Calculate outstanding amount

# COMMAND ----------

outstanding_df = (

    outstanding_df

    .withColumn(

        "outstanding_amount",

        F.when(

            F.col("collection_is_verified"),

            F.greatest(

                F.col("expected_amount")

                - F.col("confirmed_collection"),

                F.lit(0)
            )
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.36 – Calculate overpayment

# COMMAND ----------

outstanding_df = (

    outstanding_df

    .withColumn(

        "overpayment_amount",

        F.when(

            F.col("collection_is_verified"),

            F.greatest(

                F.col("confirmed_collection")

                - F.col("expected_amount"),

                F.lit(0)
            )
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.37 – Calculate installment payment status

# COMMAND ----------

outstanding_df = (

    outstanding_df

    .withColumn(

        "installment_status",

        F.when(

            ~F.col("collection_is_verified"),

            "UNKNOWN_COLLECTION"

        ).when(

            F.col("confirmed_collection")

            > F.col("expected_amount"),

            "OVERPAID"

        ).when(

            F.col("confirmed_collection")

            == F.col("expected_amount"),

            "FULLY_PAID"

        ).when(

            F.col("confirmed_collection") > 0,

            "PARTIALLY_PAID"

        ).otherwise("UNPAID")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 9 – Overdue and grace period analysis
# MAGIC Step 48.38 – Calculate reporting date and due days

# COMMAND ----------

outstanding_df = (

    outstanding_df

    .withColumn(

        "reporting_date",

        F.to_date(F.lit(reporting_date))
    )

    .withColumn(

        "days_past_due",

        F.datediff(

            "reporting_date",

            "due_date"
        )
    )

    .withColumn(

        "grace_end_date",

        F.date_add(

            "due_date",

            grace_period_days
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.39 – Calculate overdue days

# COMMAND ----------

outstanding_df = (

    outstanding_df

    .withColumn(

        "overdue_days",

        F.when(

            F.col("outstanding_amount").isNull(),

            F.lit(None).cast("int")

        ).when(

            F.col("outstanding_amount") > 0,

            F.greatest(

                F.col("days_past_due"),

                F.lit(0)
            )

        ).otherwise(0)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.40 – Implement grace period status

# COMMAND ----------

outstanding_df = (

    outstanding_df

    .withColumn(

        "grace_status",

        F.when(

            F.col("outstanding_amount").isNull(),

            "UNKNOWN_COLLECTION"

        ).when(

            F.col("outstanding_amount") == 0,

            "NO_OUTSTANDING"

        ).when(

            F.col("days_past_due") < 0,

            "NOT_DUE"

        ).when(

            F.col("days_past_due") == 0,

            "DUE_TODAY"

        ).when(

            F.col("reporting_date")

            <= F.col("grace_end_date"),

            "WITHIN_GRACE_PERIOD"

        ).otherwise(

            "GRACE_PERIOD_EXPIRED"
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.41 – Implement aging buckets

# COMMAND ----------

outstanding_df = (

    outstanding_df

    .withColumn(

        "aging_bucket",

        F.when(

            F.col("overdue_days").isNull(),

            "UNKNOWN"

        ).when(

            F.col("overdue_days") == 0,

            "NOT_OVERDUE"

        ).when(

            F.col("overdue_days") <= 30,

            "1-30 DAYS"

        ).when(

            F.col("overdue_days") <= 60,

            "31-60 DAYS"

        ).when(

            F.col("overdue_days") <= 90,

            "61-90 DAYS"

        ).otherwise("90+ DAYS")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 10 – Financial KPIs
# MAGIC
# MAGIC
# MAGIC Step 48.42 – Calculate due premium

# COMMAND ----------

outstanding_df = (

    outstanding_df

    .withColumn(

        "due_premium",

        F.when(

            F.col("due_date") <= F.col("reporting_date"),

            F.col("expected_amount")

        ).otherwise(0)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.43 – Calculate applied collection

# COMMAND ----------

outstanding_df = (

    outstanding_df

    .withColumn(

        "applied_collection",

        F.when(

            F.col("collection_is_verified"),

            F.least(

                F.col("expected_amount"),

                F.col("confirmed_collection")
            )
        )
    )

    .withColumn(

        "due_applied_collection",

        F.when(

            F.col("due_date") > F.col("reporting_date"),

            F.lit(0)

        ).otherwise(

            F.col("applied_collection")
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.44 – Calculate overdue and future outstanding

# COMMAND ----------

outstanding_df = (

    outstanding_df

    .withColumn(

        "overdue_amount",

        F.when(

            F.col("due_date") < F.col("reporting_date"),

            F.col("outstanding_amount")

        ).otherwise(0)
    )

    .withColumn(

        "future_outstanding_amount",

        F.when(

            F.col("due_date") > F.col("reporting_date"),

            F.col("outstanding_amount")

        ).otherwise(0)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.45 – Create reusable financial aggregation

# COMMAND ----------

def calculate_collection_kpis(df, keys):

    result = (

        df.groupBy(*keys)

        .agg(

            F.count("*")

            .alias("total_installments"),

            F.sum("expected_amount")

            .alias("total_expected_premium"),

            F.sum("due_premium")

            .alias("total_due_premium"),

            F.sum("recorded_payment_amount")

            .alias("total_recorded_payments"),

            F.sum("confirmed_collection")

            .alias("verified_installment_collection"),

            F.sum("outstanding_amount")

            .alias("known_outstanding_amount"),

            F.sum("overdue_amount")

            .alias("known_overdue_amount"),

            F.sum("due_applied_collection")

            .alias("due_applied_collection"),

            F.sum(

                F.when(

                    ~F.col("collection_is_verified"),

                    1

                ).otherwise(0)

            ).alias("unknown_installments"),

            F.sum(

                F.when(

                    (~F.col("collection_is_verified"))

                    & (F.col("due_premium") > 0),

                    1

                ).otherwise(0)

            ).alias("unknown_due_installments")
        )
    )

    return (

        result

        .withColumn(

            "total_outstanding_amount",

            F.when(

                F.col("unknown_installments") == 0,

                F.col("known_outstanding_amount")
            )
        )

        .withColumn(

            "collection_rate",

            F.when(

                (F.col("unknown_due_installments") == 0)

                & (F.col("total_due_premium") > 0),

                F.round(

                    F.col("due_applied_collection")

                    / F.col("total_due_premium") * 100,

                    2
                )
            )
        )

        .withColumn(

            "verification_coverage_pct",

            F.round(

                (

                    F.col("total_installments")

                    - F.col("unknown_installments")

                ) / F.col("total_installments") * 100,

                2
            )
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.46 – Overall collection KPIs

# COMMAND ----------

collection_kpi_df = calculate_collection_kpis(

    outstanding_df,

    ["currency"]
)

display(collection_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 11 – Customer, region, agent and product analytics
# MAGIC
# MAGIC
# MAGIC Step 48.47 – Prepare dimension lookups

# COMMAND ----------

customer_lookup = customer_df.select(

    "customer_sk",

    "customer_id",

    F.col("region").alias("customer_region")
)

agent_lookup = agent_df.select(

    "agent_sk",

    "agent_id",

    "agent_name"
)

product_lookup = product_df.select(

    "product_sk",

    "product_id",

    "product_name"
)

# COMMAND ----------

validate_grain(
    customer_lookup,
    ["customer_sk"],
    "Customer Lookup"
)

validate_grain(
    agent_lookup,
    ["agent_sk"],
    "Agent Lookup"
)

validate_grain(
    product_lookup,
    ["product_sk"],
    "Product Lookup"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.48 – Enrich outstanding records

# COMMAND ----------

outstanding_enriched_df = (

    outstanding_df

    .join(

        customer_lookup,

        "customer_sk",

        "left"
    )

    .join(

        agent_lookup,

        "agent_sk",

        "left"
    )

    .join(

        product_lookup,

        "product_sk",

        "left"
    )
)

assert (

    outstanding_enriched_df.count()

    == outstanding_df.count()
)

if outstanding_enriched_df.filter(

    F.col("customer_id").isNull()

    | F.col("agent_id").isNull()

    | F.col("product_id").isNull()

).count() > 0:

    raise RuntimeError("Missing dimension references")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.49 – Customer-wise outstanding

# COMMAND ----------

customer_outstanding_df = (

    calculate_collection_kpis(

        outstanding_enriched_df,

        ["customer_id", "currency"]
    )
)

display(customer_outstanding_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.50 – Region-wise collection

# COMMAND ----------

region_collection_df = (

    calculate_collection_kpis(

        outstanding_enriched_df,

        ["customer_region", "currency"]
    )
)

display(region_collection_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.51 – Agent-wise collection

# COMMAND ----------

agent_collection_df = (

    calculate_collection_kpis(

        outstanding_enriched_df,

        ["agent_id", "currency"]
    )
)

display(agent_collection_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.52 – Product-wise collection

# COMMAND ----------

product_collection_df = (

    calculate_collection_kpis(

        outstanding_enriched_df,

        ["product_id", "currency"]
    )
)

display(product_collection_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.53 – Monthly due-cohort collection

# COMMAND ----------

monthly_collection_df = (

    calculate_collection_kpis(

        outstanding_enriched_df.withColumn(

            "due_month",

            F.trunc("due_date", "month")
        ),

        ["due_month", "currency"]
    )
)

display(monthly_collection_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.54 – Aging bucket KPIs

# COMMAND ----------

aging_kpi_df = (

    calculate_collection_kpis(

        outstanding_enriched_df,

        ["aging_bucket", "currency"]
    )
)

display(aging_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.55 – Grace period KPIs

# COMMAND ----------

grace_kpi_df = (

    calculate_collection_kpis(

        outstanding_enriched_df,

        ["grace_status", "currency"]
    )
)

display(grace_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 12 – Financial reconciliation
# MAGIC
# MAGIC
# MAGIC Step 48.56 – Validate final installment grain

# COMMAND ----------

validate_grain(

    outstanding_enriched_df,

    ["schedule_id"],

    "Premium Outstanding"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.57 – Create reconciliation function

# COMMAND ----------

def reconcile(source, target, name):

    target = target.select(*source.columns)

    if (

        source.exceptAll(target).count() > 0

        or target.exceptAll(source).count() > 0
    ):

        raise RuntimeError(

            f"Reconciliation failed: {name}"
        )

    print(f"Reconciliation successful: {name}")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.58 – Reconcile expected premium

# COMMAND ----------

reconcile(

    schedule_fact_df.select(

        "schedule_id",

        "currency",

        "expected_amount"
    ),

    outstanding_enriched_df.select(

        "schedule_id",

        "currency",

        "expected_amount"
    ),

    "Expected Premium"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.59 – Reconcile recorded payments

# COMMAND ----------

source_payment_totals = (

    valid_payment_df

    .groupBy("currency")

    .agg(

        F.sum("payment_amount")

        .alias("total_amount")
    )
)

target_payment_totals = (

    outstanding_enriched_df

    .filter(F.col("payment_count") > 0)

    .groupBy("currency")

    .agg(

        F.sum("recorded_payment_amount")

        .alias("total_amount")
    )
)

reconcile(

    source_payment_totals,

    target_payment_totals,

    "Recorded Payments"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.60 – Validate financial balance equation

# COMMAND ----------

invalid_balance_df = (

    outstanding_enriched_df

    .filter(F.col("collection_is_verified"))

    .filter(

        (

            F.col("expected_amount")

            != F.col("applied_collection")

            + F.col("outstanding_amount")
        )

        |

        (

            F.col("confirmed_collection")

            != F.col("applied_collection")

            + F.col("overpayment_amount")
        )
    )
)

if invalid_balance_df.count() > 0:

    raise RuntimeError(

        "Financial balance validation failed"
    )

print("Financial reconciliation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 13 – Gold Layer publication
# MAGIC
# MAGIC
# MAGIC
# MAGIC Step 48.61 – Publish all Gold reports dynamically

# COMMAND ----------

gold_outputs = {

    "premium_outstanding":
        outstanding_enriched_df,

    "premium_collection_kpis":
        collection_kpi_df,

    "customer_outstanding_kpis":
        customer_outstanding_df,

    "region_collection_kpis":
        region_collection_df,

    "agent_collection_kpis":
        agent_collection_df,

    "product_collection_kpis":
        product_collection_df,

    "monthly_collection_kpis":
        monthly_collection_df,

    "premium_aging_kpis":
        aging_kpi_df,

    "grace_period_kpis":
        grace_kpi_df
}

for name, df in gold_outputs.items():

    target = f"{catalog}.gold.{name}"

    (

        df.write

        .format("delta")

        .mode("overwrite")

        .saveAsTable(target)
    )

    reconcile(

        df,

        spark.table(target),

        name
    )

    print("Published:", target)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.62 – SQL reporting query

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     currency,
# MAGIC     total_expected_premium,
# MAGIC     total_due_premium,
# MAGIC     total_recorded_payments,
# MAGIC     total_outstanding_amount,
# MAGIC     collection_rate,
# MAGIC     verification_coverage_pct
# MAGIC
# MAGIC FROM insurance_dev.gold.premium_collection_kpis;

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 14 – Periodic snapshot implementation
# MAGIC
# MAGIC
# MAGIC Step 48.63 – Understand periodic snapshot

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.64 – Create snapshot dataset

# COMMAND ----------

snapshot_df = outstanding_enriched_df.select(

    "schedule_id",

    "policy_id",

    "customer_id",

    "reporting_date",

    "currency",

    "expected_amount",

    "confirmed_collection",

    "outstanding_amount",

    "overdue_amount",

    "overdue_days",

    "grace_status",

    "aging_bucket",

    "collection_is_verified"
)

validate_grain(

    snapshot_df,

    ["schedule_id", "reporting_date"],

    "Outstanding Snapshot"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.65 – Publish snapshot using MERGE

# COMMAND ----------

if not spark.catalog.tableExists(snapshot_table):

    (

        snapshot_df.write

        .format("delta")

        .saveAsTable(snapshot_table)
    )

else:

    snapshot_df.createOrReplaceTempView(

        "premium_snapshot_staging"
    )

    spark.sql(f"""

        MERGE INTO {snapshot_table} t

        USING premium_snapshot_staging s

        ON t.schedule_id = s.schedule_id

        AND t.reporting_date = s.reporting_date

        WHEN MATCHED THEN UPDATE SET *

        WHEN NOT MATCHED THEN INSERT *

    """)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 15 – Incremental processing and recovery
# MAGIC
# MAGIC
# MAGIC Step 48.66 – Incremental business scenario

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.67 – Identify affected schedule IDs

# COMMAND ----------

affected_schedule_df = spark.createDataFrame(

    [("S002",)],

    ["schedule_id"]

).distinct()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.68 – Prepare incremental outstanding records

# COMMAND ----------

incremental_outstanding_df = (

    outstanding_enriched_df

    .join(

        affected_schedule_df,

        "schedule_id",

        "inner"
    )
)

validate_grain(

    incremental_outstanding_df,

    ["schedule_id"],

    "Incremental Outstanding"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.69 – Execute incremental MERGE

# COMMAND ----------

incremental_outstanding_df.createOrReplaceTempView(

    "premium_outstanding_staging"
)

spark.sql(f"""

    MERGE INTO {outstanding_table} t

    USING premium_outstanding_staging s

    ON t.schedule_id = s.schedule_id

    WHEN MATCHED THEN UPDATE SET *

    WHEN NOT MATCHED THEN INSERT *

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.70 – Understand date-driven processing

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.71 – Idempotency testing

# COMMAND ----------

previous_version = (

    spark.sql(

        f"DESCRIBE HISTORY {outstanding_table}"
    )

    .orderBy(F.desc("version"))

    .select("version")

    .first()[0]
)

# COMMAND ----------

# MAGIC %md
# MAGIC Rerun Step 48.69 using identical inputs.

# COMMAND ----------

before_df = (

    spark.read

    .option("versionAsOf", previous_version)

    .table(outstanding_table)
)

after_df = spark.table(outstanding_table)

reconcile(

    before_df,

    after_df,

    "Outstanding Idempotency"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 16 – Audit logging
# MAGIC
# MAGIC
# MAGIC Step 48.72 – Create audit table

# COMMAND ----------

spark.sql(f"""

CREATE TABLE IF NOT EXISTS {audit_table} (

    run_id STRING,

    reporting_date DATE,

    schedule_count BIGINT,

    payment_count BIGINT,

    outstanding_count BIGINT,

    unknown_collection_count BIGINT,

    processing_status STRING,

    execution_seconds DOUBLE,

    execution_timestamp TIMESTAMP

)

USING DELTA

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.73 – Prepare audit records

# COMMAND ----------

unknown_count = (

    outstanding_enriched_df

    .filter(~F.col("collection_is_verified"))

    .count()
)

execution_seconds = (

    datetime.now(timezone.utc) - start_time

).total_seconds()

status = (

    "SUCCESS"

    if unknown_count == 0

    else "PARTIAL_SUCCESS"
)

audit_df = spark.createDataFrame(

    [

        (

            run_id,

            reporting_date,

            schedule_fact_df.count(),

            valid_payment_df.count(),

            outstanding_enriched_df.count(),

            unknown_count,

            status,

            execution_seconds
        )
    ],

    """

    run_id STRING,

    reporting_date STRING,

    schedule_count LONG,

    payment_count LONG,

    outstanding_count LONG,

    unknown_collection_count LONG,

    processing_status STRING,

    execution_seconds DOUBLE

    """
)

audit_df = (

    audit_df

    .withColumn(

        "reporting_date",

        F.to_date("reporting_date")
    )

    .withColumn(

        "execution_timestamp",

        F.current_timestamp()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 48.74 – Publish audit records

# COMMAND ----------

(

    audit_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(audit_table)
)

display(audit_df)