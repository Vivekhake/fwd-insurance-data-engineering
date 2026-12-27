# Databricks notebook source
# MAGIC %md
# MAGIC Step 53.5 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.6 – Centralized configuration

# COMMAND ----------

catalog = "insurance_dev"

claim_fact = f"{catalog}.mart.fact_claim"
policy_fact = f"{catalog}.mart.fact_policy"

dim_customer = f"{catalog}.mart.dim_customer"
dim_agent = f"{catalog}.mart.dim_agent"
dim_product = f"{catalog}.mart.dim_product"
dim_date = f"{catalog}.mart.dim_date"

claims_target = f"{catalog}.gold.claims_analytics"

snapshot_table = (
    f"{catalog}.mart.fact_claims_performance_snapshot"
)

audit_table = (
    f"{catalog}.operations.claims_analytics_audit"
)

reporting_date = datetime.now(
    ZoneInfo("Asia/Singapore")
).date().isoformat()

run_id = str(uuid.uuid4())
start_time = datetime.now(timezone.utc)

rule_version = "PRACTICE_V1"

normal_days = 7
attention_days = 15
high_priority_days = 30

high_value_threshold = 50000
threshold_currency = "SGD"

source_complete = False
claim_currency_verified = False
settled_implies_approved = False

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 3 – Source validation
# MAGIC
# MAGIC
# MAGIC Step 53.7 – Validate source dependencies

# COMMAND ----------

required_tables = [
    claim_fact,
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

print("Source dependency validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.8 – Read source tables

# COMMAND ----------

claims_df = spark.table(claim_fact)
policy_df = spark.table(policy_fact)

customer_df = spark.table(dim_customer)
agent_df = spark.table(dim_agent)
product_df = spark.table(dim_product)
date_df = spark.table(dim_date)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.9 – Source profiling

# COMMAND ----------

datasets = {
    "Claims Fact": claims_df,
    "Policy Fact": policy_df,
    "Customer Dimension": customer_df,
    "Agent Dimension": agent_df,
    "Product Dimension": product_df,
    "Date Dimension": date_df
}

for name, df in datasets.items():

    print("\nDataset:", name)
    print("Record count:", df.count())

    df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.10 – Display existing claims

# COMMAND ----------

display(claims_df.limit(10))

# COMMAND ----------

display(
    claims_df
    .groupBy("claim_status")
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 4 – Reusable validation functions
# MAGIC
# MAGIC
# MAGIC Step 53.11 – Mandatory column validation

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

    print(f"{name}: Column validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.12 – Grain validation

# COMMAND ----------

def validate_grain(df, keys, name):

    invalid_condition = F.lit(False)

    for key in keys:

        invalid_condition = (
            invalid_condition

            | F.col(key).isNull()

            | (
                F.trim(
                    F.col(key).cast("string")
                ) == ""
            )
        )

    invalid_count = df.filter(
        invalid_condition
    ).count()

    duplicates = (
        df.groupBy(*keys)
        .count()
        .filter("count > 1")
    )

    duplicate_count = duplicates.count()

    if invalid_count or duplicate_count:

        display(duplicates)

        raise RuntimeError(
            f"{name}: Grain validation failed. "
            f"Invalid keys: {invalid_count}, "
            f"Duplicate groups: {duplicate_count}"
        )

    print(f"{name}: Grain validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.13 – Optional column handling

# COMMAND ----------

def add_optional_columns(df, config):

    for name, data_type in config.items():

        if name not in df.columns:

            df = df.withColumn(
                name,
                F.lit(None).cast(data_type)
            )

            print("Unavailable:", name)

    return df

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.14 – Safe percentage function

# COMMAND ----------

def safe_percentage(numerator, denominator):

    return F.when(
        denominator > 0,

        F.round(
            numerator / denominator * 100,
            2
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 5 – Claims Fact validation
# MAGIC
# MAGIC
# MAGIC Step 53.15 – Validate mandatory columns

# COMMAND ----------

validate_columns(
    claims_df,
    [
        "claim_id",
        "policy_id",
        "customer_sk",
        "agent_sk",
        "product_sk",
        "claim_date_sk",
        "claim_amount",
        "claim_status"
    ],
    "Claims Fact"
)

validate_grain(
    claims_df,
    ["claim_id"],
    "Claims Fact"
)

source_claim_count = claims_df.count()

if source_claim_count == 0:

    raise RuntimeError(
        "Claims Fact is empty. Recover Step 41."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.16 – Handle missing optional columns

# COMMAND ----------

claims_df = add_optional_columns(
    claims_df,
    {
        "approved_amount": "decimal(20,2)",
        "settled_amount": "decimal(20,2)",
        "approval_date_sk": "long",
        "settlement_date_sk": "long",
        "currency": "string",
        "customer_sk_lookup_method": "string",
        "agent_sk_lookup_method": "string"
    }
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 6 – Financial and status transformation
# MAGIC
# MAGIC
# MAGIC Step 53.17 – Standardize identifiers and amounts

# COMMAND ----------

claims_cleaned_df = (
    claims_df

    .withColumn(
        "claim_id",
        F.trim(F.col("claim_id").cast("string"))
    )

    .withColumn(
        "policy_id",
        F.trim(F.col("policy_id").cast("string"))
    )
)

for c in [
    "claim_amount",
    "approved_amount",
    "settled_amount"
]:

    claims_cleaned_df = (
        claims_cleaned_df

        .withColumn(
            f"raw_{c}",
            F.col(c).cast("string")
        )

        .withColumn(
            c,
            F.expr(
                f"try_cast({c} AS DECIMAL(20,2))"
            )
        )
    )

validate_grain(
    claims_cleaned_df,
    ["claim_id"],
    "Normalized Claims"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.18 – Standardize claim status

# COMMAND ----------

claims_cleaned_df = (
    claims_cleaned_df

    .withColumn(
        "raw_claim_status",
        F.col("claim_status")
    )

    .withColumn(
        "claim_status",
        F.upper(F.trim("claim_status"))
    )

    .withColumn(
        "claim_status",

        F.when(
            F.col("claim_status").isin(
                "APPROVED",
                "REJECTED",
                "PENDING",
                "SETTLED"
            ),

            F.col("claim_status")

        ).otherwise("UNKNOWN")
    )
)

display(
    claims_cleaned_df

    .groupBy(
        "raw_claim_status",
        "claim_status"
    )

    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.19 – Validate claim amounts

# COMMAND ----------

invalid_amount_condition = (
    F.col("claim_amount").isNull()

    | (F.col("claim_amount") < 0)
)

for c in ["approved_amount", "settled_amount"]:

    invalid_amount_condition = (
        invalid_amount_condition

        | (F.col(c) < 0)

        | (
            F.col(f"raw_{c}").isNotNull()
            & F.col(c).isNull()
        )
    )

invalid_claim_amount_df = (
    claims_cleaned_df

    .filter(invalid_amount_condition)
)

if invalid_claim_amount_df.count() > 0:

    display(invalid_claim_amount_df)

    raise RuntimeError(
        "Invalid claim financial information"
    )

print("Financial amount validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.20 – Identify financial inconsistencies

# COMMAND ----------

claims_cleaned_df = (
    claims_cleaned_df

    .withColumn(
        "financial_review_required",

        F.coalesce(
            (
                F.col("approved_amount")
                > F.col("claim_amount")
            )

            | (
                F.col("settled_amount")
                > F.col("approved_amount")
            )

            | (
                F.col("settled_amount")
                > F.col("claim_amount")
            ),

            F.lit(False)
        )
    )
)

display(
    claims_cleaned_df.filter(
        "financial_review_required = true"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 7 – Currency validation
# MAGIC
# MAGIC
# MAGIC Step 53.21 – Prepare policy currency lookup

# COMMAND ----------

validate_columns(
    policy_df,
    ["policy_id", "currency"],
    "Policy Fact"
)

policy_currency_lookup = (
    policy_df

    .select(
        F.trim(
            F.col("policy_id").cast("string")
        ).alias("policy_id"),

        F.upper(
            F.trim("currency")
        ).alias("policy_currency")
    )
)

validate_grain(
    policy_currency_lookup,
    ["policy_id"],
    "Policy Currency Lookup"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.22 – Enrich claim currency

# COMMAND ----------

claims_cleaned_df = (
    claims_cleaned_df

    .withColumn(
        "currency",
        F.upper(F.trim("currency"))
    )

    .join(
        policy_currency_lookup,
        "policy_id",
        "left"
    )

    .withColumn(
        "currency_lookup_method",

        F.when(
            F.col("currency").isNotNull(),
            "CLAIM_FACT"
        )

        .when(
            F.lit(claim_currency_verified)

            & F.col("policy_currency").isNotNull(),

            "VERIFIED_POLICY_CURRENCY"
        )

        .otherwise("UNAVAILABLE")
    )

    .withColumn(
        "currency",

        F.when(
            F.lit(claim_currency_verified),

            F.coalesce(
                "currency",
                "policy_currency"
            )

        ).otherwise(F.col("currency"))
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.23 – Validate currency

# COMMAND ----------

invalid_currency_df = (
    claims_cleaned_df

    .filter(
        F.col("currency").isNull()

        | (~F.col("currency").rlike("^[A-Z]{3}$"))
    )
)

if invalid_currency_df.count() > 0:

    display(invalid_currency_df)

    raise RuntimeError(
        "Claim currency unavailable or invalid. "
        "Verify Step 41 currency mapping."
    )

print("Currency validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 8 – Dimension enrichment
# MAGIC
# MAGIC
# MAGIC Step 53.24 – Prepare Customer Dimension

# COMMAND ----------

validate_columns(
    customer_df,
    [
        "customer_sk",
        "customer_id",
        "customer_name",
        "region"
    ],
    "Customer Dimension"
)

customer_lookup = (
    customer_df

    .select(
        "customer_sk",
        "customer_id",
        "customer_name",

        F.col("region")
        .alias("customer_region")
    )
)

validate_grain(
    customer_lookup,
    ["customer_sk"],
    "Customer Lookup"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.25 – Prepare Agent Dimension

# COMMAND ----------

validate_columns(
    agent_df,
    [
        "agent_sk",
        "agent_id",
        "agent_name"
    ],
    "Agent Dimension"
)

agent_lookup = (
    agent_df

    .select(
        "agent_sk",
        "agent_id",
        "agent_name"
    )
)

validate_grain(
    agent_lookup,
    ["agent_sk"],
    "Agent Lookup"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.26 – Prepare Product Dimension

# COMMAND ----------

validate_columns(
    product_df,
    [
        "product_sk",
        "product_id",
        "product_name"
    ],
    "Product Dimension"
)

product_lookup = (
    product_df

    .select(
        "product_sk",
        "product_id",
        "product_name"
    )
)

validate_grain(
    product_lookup,
    ["product_sk"],
    "Product Lookup"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.27 – Join Claims Fact and Dimensions

# COMMAND ----------

claims_enriched_df = (
    claims_cleaned_df

    .drop(
        "customer_id",
        "customer_name",
        "customer_region",
        "agent_id",
        "agent_name",
        "product_id",
        "product_name"
    )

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

display(claims_enriched_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.28 – Validate join count

# COMMAND ----------

after_join_count = claims_enriched_df.count()

if source_claim_count != after_join_count:

    raise RuntimeError(
        "Claims count changed after dimension joins"
    )

print("Before join:", source_claim_count)
print("After join:", after_join_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.29 – Referential integrity validation

# COMMAND ----------

invalid_reference_df = (
    claims_enriched_df

    .filter(
        F.col("customer_id").isNull()

        | F.col("agent_id").isNull()

        | F.col("product_id").isNull()
    )
)

if invalid_reference_df.count() > 0:

    display(invalid_reference_df)

    raise RuntimeError(
        "Claims dimension lookup failed. "
        "Recover Step 41 dimension relationships."
    )

print("Referential integrity successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.30 – Validate historical dimension attribution

# COMMAND ----------

display(
    claims_enriched_df

    .groupBy(
        "customer_sk_lookup_method",
        "agent_sk_lookup_method"
    )

    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 9 – Role-playing Date Dimension
# MAGIC
# MAGIC
# MAGIC Step 53.31 – Prepare Date Dimension

# COMMAND ----------

validate_columns(
    date_df,
    ["date_sk", "full_date"],
    "Date Dimension"
)

date_lookup = (
    date_df

    .select(
        F.col("date_sk")
        .cast("string")
        .alias("date_sk"),

        F.to_date("full_date")
        .alias("full_date")
    )
)

validate_grain(
    date_lookup,
    ["date_sk"],
    "Date Lookup"
)

if date_lookup.filter(
    F.col("full_date").isNull()
).count() > 0:

    raise RuntimeError(
        "Invalid Date Dimension records"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.32 – Join Date Dimension multiple times

# COMMAND ----------

date_mapping = [
    ("claim_date_sk", "claim_date"),
    ("approval_date_sk", "approval_date"),
    ("settlement_date_sk", "settlement_date")
]

for key_column, date_column in date_mapping:

    lookup_df = (
        date_lookup

        .select(
            F.col("date_sk")
            .alias(key_column),

            F.col("full_date")
            .alias(date_column)
        )
    )

    claims_enriched_df = (
        claims_enriched_df

        .drop(date_column)

        .withColumn(
            key_column,
            F.col(key_column).cast("string")
        )

        .join(
            lookup_df,
            key_column,
            "left"
        )
    )

assert (
    claims_enriched_df.count()
    == source_claim_count
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.33 – Understand role-playing dimensions

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.34 – Validate date relationships

# COMMAND ----------

invalid_date_df = (
    claims_enriched_df

    .filter(
        F.col("claim_date").isNull()

        | (
            F.col("approval_date_sk").isNotNull()
            & F.col("approval_date").isNull()
        )

        | (
            F.col("settlement_date_sk").isNotNull()
            & F.col("settlement_date").isNull()
        )
    )
)

if invalid_date_df.count() > 0:

    display(invalid_date_df)

    raise RuntimeError(
        "Claims date dimension lookup failed"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.35 – Validate chronological order

# COMMAND ----------

report_date = F.to_date(
    F.lit(reporting_date)
)

invalid_date_sequence_df = (
    claims_enriched_df

    .filter(
        (F.col("claim_date") > report_date)

        | (
            F.col("approval_date")
            < F.col("claim_date")
        )

        | (
            F.col("settlement_date")
            < F.col("claim_date")
        )

        | (
            F.col("settlement_date")
            < F.col("approval_date")
        )

        | (
            F.col("approval_date") > report_date
        )

        | (
            F.col("settlement_date") > report_date
        )
    )
)

if invalid_date_sequence_df.count() > 0:

    display(invalid_date_sequence_df)

    raise RuntimeError(
        "Invalid claim date sequence"
    )

print("Date validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 10 – Claims status indicators
# MAGIC
# MAGIC
# MAGIC Step 53.36 – Generate business flags

# COMMAND ----------

status_mapping = {
    "is_approved": "APPROVED",
    "is_rejected": "REJECTED",
    "is_pending": "PENDING",
    "is_settled": "SETTLED",
    "is_unknown": "UNKNOWN"
}

for column_name, status in status_mapping.items():

    claims_enriched_df = (
        claims_enriched_df

        .withColumn(
            column_name,

            F.when(
                F.col("claim_status") == status,
                1
            ).otherwise(0)
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 11 – Claims settlement analysis
# MAGIC
# MAGIC
# MAGIC Step 53.37 – Calculate approval duration

# COMMAND ----------

claims_enriched_df = (
    claims_enriched_df

    .withColumn(
        "approval_days",

        F.datediff(
            F.col("approval_date"),
            F.col("claim_date")
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.38 – Calculate settlement duration

# COMMAND ----------

claims_enriched_df = (
    claims_enriched_df

    .withColumn(
        "settlement_days",

        F.when(
            F.col("claim_status") == "SETTLED",

            F.datediff(
                F.col("settlement_date"),
                F.col("claim_date")
            )
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.39 – Calculate approval-to-settlement duration

# COMMAND ----------

claims_enriched_df = (
    claims_enriched_df

    .withColumn(
        "approval_to_settlement_days",

        F.when(
            F.col("claim_status") == "SETTLED",

            F.datediff(
                F.col("settlement_date"),
                F.col("approval_date")
            )
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.40 – Calculate settlement amount ratio

# COMMAND ----------

claims_enriched_df = (
    claims_enriched_df

    .withColumn(
        "settlement_amount_ratio",

        F.when(
            (F.col("claim_status") == "SETTLED")

            & F.col("settled_amount").isNotNull(),

            safe_percentage(
                F.col("settled_amount"),
                F.col("claim_amount")
            )
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.41 – Generate settlement availability flags

# COMMAND ----------

claims_enriched_df = (
    claims_enriched_df

    .withColumn(
        "settlement_amount_available",

        (
            (F.col("claim_status") == "SETTLED")

            & F.col("settled_amount").isNotNull()
        )
    )

    .withColumn(
        "settlement_duration_available",

        (
            (F.col("claim_status") == "SETTLED")

            & F.col("settlement_days").isNotNull()
        )
    )

    .withColumn(
        "settlement_data_status",

        F.when(
            F.col("claim_status") != "SETTLED",
            "NOT_APPLICABLE"
        )

        .when(
            F.col("settled_amount").isNotNull()

            & F.col("settlement_date").isNotNull(),

            "COMPLETE"
        )

        .otherwise("INCOMPLETE")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 12 – Pending claims aging
# MAGIC
# MAGIC
# MAGIC Step 53.42 – Calculate pending days

# COMMAND ----------

claims_enriched_df = (
    claims_enriched_df

    .withColumn(
        "reporting_date",
        F.to_date(F.lit(reporting_date))
    )

    .withColumn(
        "pending_days",

        F.when(
            F.col("claim_status") == "PENDING",

            F.datediff(
                F.col("reporting_date"),
                F.col("claim_date")
            )
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.43 – Generate aging buckets

# COMMAND ----------

claims_enriched_df = (
    claims_enriched_df

    .withColumn(
        "pending_aging_category",

        F.when(
            F.col("claim_status") != "PENDING",
            "NOT_APPLICABLE"
        )

        .when(
            F.col("pending_days").isNull()

            | (F.col("pending_days") < 0),

            "UNKNOWN"
        )

        .when(
            F.col("pending_days") <= normal_days,
            "NORMAL"
        )

        .when(
            F.col("pending_days") <= attention_days,
            "ATTENTION_REQUIRED"
        )

        .when(
            F.col("pending_days") <= high_priority_days,
            "HIGH_PRIORITY"
        )

        .otherwise("CRITICAL")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.44 – Generate pending claim priority

# COMMAND ----------

claims_enriched_df = (
    claims_enriched_df

    .withColumn(
        "priority_level",

        F.when(
            F.col("pending_aging_category") == "CRITICAL",
            1
        )

        .when(
            F.col("pending_aging_category") == "HIGH_PRIORITY",
            2
        )

        .when(
            F.col("pending_aging_category") == "ATTENTION_REQUIRED",
            3
        )

        .when(
            F.col("pending_aging_category") == "NORMAL",
            4
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.45 – Generate recommended action

# COMMAND ----------

claims_enriched_df = (
    claims_enriched_df

    .withColumn(
        "recommended_action",

        F.when(
            F.col("priority_level") == 1,
            "ESCALATE_FOR_REVIEW"
        )

        .when(
            F.col("priority_level") == 2,
            "PRIORITIZE_INVESTIGATION"
        )

        .when(
            F.col("priority_level") == 3,
            "FOLLOW_UP_WITH_CLAIMS_TEAM"
        )

        .when(
            F.col("priority_level") == 4,
            "CONTINUE_NORMAL_PROCESSING"
        )

        .when(
            F.col("pending_aging_category") == "UNKNOWN",
            "REVIEW_MISSING_INFORMATION"
        )

        .otherwise("NOT_APPLICABLE")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 13 – High-value claims analysis
# MAGIC
# MAGIC
# MAGIC Step 53.46 – Identify high-value claims

# COMMAND ----------

claims_enriched_df = (
    claims_enriched_df

    .withColumn(
        "claim_value_category",

        F.when(
            F.col("currency") != threshold_currency,
            "RULE_UNAVAILABLE"
        )

        .when(
            F.col("claim_amount")
            >= high_value_threshold,

            "HIGH_VALUE"
        )

        .otherwise("STANDARD")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.47 – Generate high-value pending indicator

# COMMAND ----------

claims_enriched_df = (
    claims_enriched_df

    .withColumn(
        "is_high_value_pending",

        F.when(
            F.col("claim_status") != "PENDING",
            False
        )

        .when(
            F.col("claim_value_category")
            == "RULE_UNAVAILABLE",

            F.lit(None).cast("boolean")
        )

        .otherwise(
            F.col("claim_value_category")
            == "HIGH_VALUE"
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 14 – Final Claims Analytics dataset
# MAGIC
# MAGIC
# MAGIC Step 53.48 – Generate reporting attributes

# COMMAND ----------

claims_analytics_df = (
    claims_enriched_df

    .withColumn(
        "claim_month",
        F.trunc("claim_date", "month")
    )

    .withColumn(
        "claim_year",
        F.year("claim_date")
    )

    .withColumn(
        "claim_quarter",
        F.quarter("claim_date")
    )

    .withColumn(
        "customer_region",

        F.coalesce(
            "customer_region",
            F.lit("UNKNOWN_REGION")
        )
    )

    .withColumn(
        "rule_version",
        F.lit(rule_version)
    )

    .withColumn(
        "source_complete",
        F.lit(source_complete)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.49 – Select final columns

# COMMAND ----------

claims_analytics_df = (
    claims_analytics_df

    .select(
        "claim_id",
        "policy_id",
        "customer_id",
        "agent_id",
        "product_id",
        "product_name",
        "customer_region",

        "claim_date",
        "approval_date",
        "settlement_date",

        "claim_amount",
        "approved_amount",
        "settled_amount",
        "currency",

        "claim_status",
        "raw_claim_status",

        "is_approved",
        "is_rejected",
        "is_pending",
        "is_settled",
        "is_unknown",

        "approval_days",
        "settlement_days",
        "approval_to_settlement_days",
        "settlement_amount_ratio",

        "settlement_amount_available",
        "settlement_duration_available",
        "settlement_data_status",

        "pending_days",
        "pending_aging_category",
        "priority_level",
        "recommended_action",

        "claim_value_category",
        "is_high_value_pending",
        "financial_review_required",

        "customer_sk_lookup_method",
        "agent_sk_lookup_method",
        "currency_lookup_method",

        "claim_month",
        "claim_quarter",
        "claim_year",

        "reporting_date",
        "source_complete",
        "rule_version"
    )
)

validate_grain(
    claims_analytics_df,
    ["claim_id"],
    "Claims Analytics"
)

display(claims_analytics_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 15 – Claims KPI generation
# MAGIC
# MAGIC
# MAGIC Step 53.50 – Create reusable KPI function

# COMMAND ----------

def calculate_claims_kpis(df, keys):

    result = (
        df.groupBy(*keys)

        .agg(
            F.countDistinct("claim_id")
            .alias("total_claims"),

            F.countDistinct("customer_id")
            .alias("total_claimants"),

            F.sum("claim_amount")
            .alias("total_claim_amount"),

            F.avg("claim_amount")
            .alias("average_claim_amount"),

            F.sum("is_approved")
            .alias("approved_claims"),

            F.sum("is_rejected")
            .alias("rejected_claims"),

            F.sum("is_pending")
            .alias("pending_claims"),

            F.sum("is_settled")
            .alias("settled_claims"),

            F.sum("is_unknown")
            .alias("unknown_claims"),

            F.sum(
                F.when(
                    F.col("is_pending") == 1,
                    F.col("claim_amount")
                ).otherwise(0)
            ).alias("pending_requested_amount"),

            F.sum(
                F.when(
                    F.col("is_settled") == 1,
                    F.col("claim_amount")
                ).otherwise(0)
            ).alias("settled_claim_requested_amount"),

            F.sum("approved_amount")
            .alias("recorded_approved_amount"),

            F.sum(
                F.when(
                    F.col("settlement_amount_available"),
                    F.col("settled_amount")
                )
            ).alias("recorded_settled_amount"),

            F.sum(
                F.col(
                    "settlement_amount_available"
                ).cast("long")
            ).alias("settlement_amount_available_count"),

            F.sum(
                F.col(
                    "settlement_duration_available"
                ).cast("long")
            ).alias("settlement_duration_available_count"),

            F.avg("settlement_days")
            .alias("average_settlement_days"),

            F.avg("pending_days")
            .alias("average_pending_days"),

            F.sum(
                F.when(
                    F.col("pending_aging_category")
                    == "CRITICAL",

                    1
                ).otherwise(0)
            ).alias("critical_pending_claims")
        )
    )

    return result

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.51 – Create reusable business ratio function

# COMMAND ----------

def add_claims_ratios(df):

    return (
        df

        .withColumn(
            "approved_status_share",

            safe_percentage(
                F.col("approved_claims"),
                F.col("total_claims")
            )
        )

        .withColumn(
            "rejection_share",

            safe_percentage(
                F.col("rejected_claims"),
                F.col("total_claims")
            )
        )

        .withColumn(
            "pending_rate",

            safe_percentage(
                F.col("pending_claims"),
                F.col("total_claims")
            )
        )

        .withColumn(
            "settlement_rate",

            safe_percentage(
                F.col("settled_claims"),
                F.col("total_claims")
            )
        )

        .withColumn(
            "approval_decision_rate",

            F.when(
                F.lit(settled_implies_approved)

                & (F.col("unknown_claims") == 0),

                safe_percentage(
                    F.col("approved_claims")
                    + F.col("settled_claims"),

                    F.col("approved_claims")
                    + F.col("settled_claims")
                    + F.col("rejected_claims")
                )
            )
        )

        .withColumn(
            "settlement_amount_coverage_pct",

            safe_percentage(
                F.col(
                    "settlement_amount_available_count"
                ),

                F.col("settled_claims")
            )
        )

        .withColumn(
            "settlement_duration_coverage_pct",

            safe_percentage(
                F.col(
                    "settlement_duration_available_count"
                ),

                F.col("settled_claims")
            )
        )

        .withColumn(
            "total_settled_amount",

            F.when(
                F.lit(source_complete)

                & (
                    F.col("settlement_amount_available_count")
                    == F.col("settled_claims")
                ),

                F.coalesce(
                    F.col("recorded_settled_amount"),
                    F.lit(0)
                )
            )
        )

        .withColumn(
            "settlement_amount_ratio",

            safe_percentage(
                F.col("total_settled_amount"),

                F.col("settled_claim_requested_amount")
            )
        )

        .withColumn(
            "reporting_date",
            F.to_date(F.lit(reporting_date))
        )

        .withColumn(
            "source_complete",
            F.lit(source_complete)
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.52 – Generate overall claims summary%md
# MAGIC

# COMMAND ----------

claims_summary_df = add_claims_ratios(
    calculate_claims_kpis(
        claims_analytics_df,
        ["currency"]
    )
)

display(claims_summary_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 16 – Status-wise claims analytics
# MAGIC
# MAGIC
# MAGIC Step 53.54 – Generate status KPIs

# COMMAND ----------

claims_status_df = (
    claims_analytics_df

    .groupBy(
        "claim_status",
        "currency"
    )

    .agg(
        F.countDistinct("claim_id")
        .alias("total_claims"),

        F.sum("claim_amount")
        .alias("total_claim_amount")
    )
)

status_window = Window.partitionBy("currency")

claims_status_df = (
    claims_status_df

    .withColumn(
        "status_percentage",

        safe_percentage(
            F.col("total_claims"),

            F.sum("total_claims")
            .over(status_window)
        )
    )

    .withColumn(
        "reporting_date",
        F.to_date(F.lit(reporting_date))
    )
)

display(claims_status_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 17 – Customer, agent, product and region analytics
# MAGIC
# MAGIC
# MAGIC Step 53.55 – Customer-wise claims KPIs

# COMMAND ----------

customer_claims_df = add_claims_ratios(
    calculate_claims_kpis(
        claims_analytics_df,

        ["customer_id", "currency"]
    )
)

display(customer_claims_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.56 – Agent-wise claims KPIs

# COMMAND ----------

agent_claims_df = add_claims_ratios(
    calculate_claims_kpis(
        claims_analytics_df,

        ["agent_id", "currency"]
    )
)

display(agent_claims_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.57 – Product-wise claims KPIs

# COMMAND ----------

product_claims_df = add_claims_ratios(
    calculate_claims_kpis(
        claims_analytics_df,

        ["product_id", "currency"]
    )
)

display(product_claims_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.58 – Region-wise claims KPIs

# COMMAND ----------

region_claims_df = add_claims_ratios(
    calculate_claims_kpis(
        claims_analytics_df,

        ["customer_region", "currency"]
    )
)

display(region_claims_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 18 – Settlement KPIs
# MAGIC
# MAGIC
# MAGIC Step 53.59 – Generate settlement summary

# COMMAND ----------

claims_settlement_df = (
    claims_summary_df

    .select(
        "currency",
        "settled_claims",
        "settled_claim_requested_amount",
        "recorded_settled_amount",
        "total_settled_amount",
        "average_settlement_days",
        "settlement_amount_available_count",
        "settlement_duration_available_count",
        "settlement_amount_coverage_pct",
        "settlement_duration_coverage_pct",
        "settlement_amount_ratio",
        "reporting_date",
        "source_complete"
    )
)

display(claims_settlement_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.60 – Understand missing settlement information

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 19 – Pending claims aging report
# MAGIC
# MAGIC
# MAGIC Step 53.61 – Generate aging summary

# COMMAND ----------

pending_aging_df = (
    claims_analytics_df

    .filter(
        F.col("claim_status") == "PENDING"
    )

    .groupBy(
        "pending_aging_category",
        "currency"
    )

    .agg(
        F.countDistinct("claim_id")
        .alias("pending_claims"),

        F.sum("claim_amount")
        .alias("pending_requested_amount"),

        F.avg("pending_days")
        .alias("average_pending_days"),

        F.max("pending_days")
        .alias("maximum_pending_days")
    )

    .withColumn(
        "reporting_date",
        F.to_date(F.lit(reporting_date))
    )
)

display(pending_aging_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.62 – Create follow-up ranking

# COMMAND ----------

priority_window = (

    Window

    .partitionBy("currency")

    .orderBy(
        F.col("priority_level").asc_nulls_last(),

        F.col("pending_days").desc_nulls_last(),

        F.col("claim_amount").desc(),

        F.col("claim_id").asc()
    )
)

claims_followup_df = (
    claims_analytics_df

    .filter(
        F.col("claim_status") == "PENDING"
    )

    .withColumn(
        "followup_rank",

        F.row_number()
        .over(priority_window)
    )

    .select(
        "claim_id",
        "policy_id",
        "customer_id",
        "agent_id",
        "claim_amount",
        "currency",
        "pending_days",
        "pending_aging_category",
        "priority_level",
        "followup_rank",
        "recommended_action",
        "reporting_date"
    )
)

display(claims_followup_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 20 – Monthly claims analytics
# MAGIC
# MAGIC
# MAGIC Step 53.63 – Generate monthly claim submission KPIs

# COMMAND ----------

monthly_claims_df = add_claims_ratios(
    calculate_claims_kpis(
        claims_analytics_df,

        ["claim_month", "currency"]
    )
)

display(
    monthly_claims_df.orderBy("claim_month")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.64 – Generate monthly settlement analytics

# COMMAND ----------

monthly_settlement_df = (
    claims_analytics_df

    .filter(
        (F.col("claim_status") == "SETTLED")

        & F.col("settlement_date").isNotNull()
    )

    .withColumn(
        "settlement_month",

        F.trunc("settlement_date", "month")
    )

    .groupBy(
        "settlement_month",
        "currency"
    )

    .agg(
        F.countDistinct("claim_id")
        .alias("dated_settled_claims"),

        F.sum("settled_amount")
        .alias("recorded_settled_amount"),

        F.count("settled_amount")
        .alias("settled_amount_available_count"),

        F.avg("settlement_days")
        .alias("average_settlement_days")
    )

    .withColumn(
        "reporting_date",
        F.to_date(F.lit(reporting_date))
    )
)

display(monthly_settlement_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 21 – Expected business dashboard

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 22 – Data quality and reconciliation
# MAGIC
# MAGIC
# MAGIC Step 53.65 – Reusable reconciliation function

# COMMAND ----------

def reconcile(source, target, name):

    target = target.select(*source.columns)

    source_difference = (
        source.exceptAll(target).count()
    )

    target_difference = (
        target.exceptAll(source).count()
    )

    if source_difference or target_difference:

        raise RuntimeError(
            f"Reconciliation failed: {name}"
        )

    print(
        f"Reconciliation successful: {name}"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.66 – Validate source and target count

# COMMAND ----------

target_claim_count = (
    claims_analytics_df.count()
)

if source_claim_count != target_claim_count:

    raise RuntimeError(
        "Source-target claims count mismatch"
    )

print("Source count:", source_claim_count)
print("Target count:", target_claim_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.67 – Validate status indicators

# COMMAND ----------

invalid_status_df = (
    claims_analytics_df

    .filter(
        (
            F.col("is_approved")
            + F.col("is_rejected")
            + F.col("is_pending")
            + F.col("is_settled")
            + F.col("is_unknown")
        ) != 1
    )
)

if invalid_status_df.count() > 0:

    raise RuntimeError(
        "Invalid claim status classification"
    )

print("Status validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.68 – Financial reconciliation

# COMMAND ----------

source_financial_df = (
    claims_cleaned_df

    .groupBy("currency")

    .agg(
        F.sum("claim_amount")
        .alias("total_claim_amount")
    )
)

target_financial_df = (
    claims_analytics_df

    .groupBy("currency")

    .agg(
        F.sum("claim_amount")
        .alias("total_claim_amount")
    )
)

reconcile(
    source_financial_df,
    target_financial_df,
    "Claims Financial Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.69 – Validate all aggregate datasets

# COMMAND ----------

aggregate_datasets = {
    "Customer Claims": customer_claims_df,
    "Agent Claims": agent_claims_df,
    "Product Claims": product_claims_df,
    "Region Claims": region_claims_df,
    "Monthly Claims": monthly_claims_df,
    "Status Claims": claims_status_df
}

expected_totals = (
    claims_analytics_df

    .groupBy("currency")

    .agg(
        F.count("*")
        .alias("total_claims"),

        F.sum("claim_amount")
        .alias("total_claim_amount")
    )
)

for name, df in aggregate_datasets.items():

    actual_totals = (
        df.groupBy("currency")

        .agg(
            F.sum("total_claims")
            .alias("total_claims"),

            F.sum("total_claim_amount")
            .alias("total_claim_amount")
        )
    )

    reconcile(
        expected_totals,
        actual_totals,
        name
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.70 – Validate settlement amounts

# COMMAND ----------

source_settlement_df = (
    claims_analytics_df

    .groupBy("currency")

    .agg(
        F.sum(
            F.when(
                F.col("claim_status") == "SETTLED",
                F.col("settled_amount")
            )
        ).alias("recorded_settled_amount")
    )
)

reconcile(
    source_settlement_df,

    claims_settlement_df.select(
        "currency",
        "recorded_settled_amount"
    ),

    "Settlement Amount Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.71 – Generate data quality report

# COMMAND ----------

quality_df = (
    claims_analytics_df

    .agg(
        F.count("*")
        .alias("total_claims"),

        F.sum("is_unknown")
        .alias("unknown_status_count"),

        F.sum(
            F.when(
                F.col("settlement_data_status")
                == "INCOMPLETE",
                1
            ).otherwise(0)
        ).alias("incomplete_settlement_count"),

        F.sum(
            F.col(
                "financial_review_required"
            ).cast("long")
        ).alias("financial_review_count"),

        F.sum(
            F.when(
                (
                    F.col("customer_sk_lookup_method")
                    == "CURRENT_FALLBACK"
                )

                | (
                    F.col("agent_sk_lookup_method")
                    == "CURRENT_FALLBACK"
                ),

                1
            ).otherwise(0)
        ).alias("historical_fallback_count"),

        F.sum(
            F.when(
                F.col("customer_sk_lookup_method").isNull()

                | F.col("agent_sk_lookup_method").isNull(),

                1
            ).otherwise(0)
        ).alias("unknown_lookup_method_count")
    )

    .withColumn(
        "reporting_date",
        F.to_date(F.lit(reporting_date))
    )

    .withColumn(
        "run_id",
        F.lit(run_id)
    )
)

display(quality_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 23 – Gold Layer publication
# MAGIC
# MAGIC
# MAGIC Step 53.72 – Configure target tables

# COMMAND ----------

gold_outputs = {

    "claims_analytics": (
        claims_analytics_df,
        ["claim_id"]
    ),

    "claims_summary": (
        claims_summary_df,
        ["currency"]
    ),

    "claims_status_kpis": (
        claims_status_df,
        ["claim_status", "currency"]
    ),

    "claims_settlement_kpis": (
        claims_settlement_df,
        ["currency"]
    ),

    "claims_pending_aging": (
        pending_aging_df,
        ["pending_aging_category", "currency"]
    ),

    "customer_claims_kpis": (
        customer_claims_df,
        ["customer_id", "currency"]
    ),

    "agent_claims_kpis": (
        agent_claims_df,
        ["agent_id", "currency"]
    ),

    "product_claims_kpis": (
        product_claims_df,
        ["product_id", "currency"]
    ),

    "region_claims_kpis": (
        region_claims_df,
        ["customer_region", "currency"]
    ),

    "monthly_claims_kpis": (
        monthly_claims_df,
        ["claim_month", "currency"]
    ),

    "monthly_claims_settlement_kpis": (
        monthly_settlement_df,
        ["settlement_month", "currency"]
    ),

    "claims_followup_priority": (
        claims_followup_df,
        ["claim_id"]
    ),

    "claims_analytics_data_quality": (
        quality_df,
        ["run_id"]
    )
}

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.73 – Validate target grain before publication

# COMMAND ----------

for name, (df, keys) in gold_outputs.items():

    validate_grain(
        df,
        keys,
        name
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.74 – Check existing target schemas

# COMMAND ----------

for name, (df, keys) in gold_outputs.items():

    target = f"{catalog}.gold.{name}"

    if spark.catalog.tableExists(target):

        existing_df = spark.table(target)

        if dict(existing_df.dtypes) != dict(df.dtypes):

            raise RuntimeError(
                f"Existing target schema differs: {target}. "
                "Review before overwriting."
            )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.75 – Publish Gold Delta tables

# COMMAND ----------

published_tables = []

for name, (df, keys) in gold_outputs.items():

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

    published_tables.append(target)

    print("Published:", target)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.76 – Verify target tables

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN insurance_dev.gold;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.77 – Query Claims Summary

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     currency,
# MAGIC     total_claims,
# MAGIC     total_claim_amount,
# MAGIC     approved_claims,
# MAGIC     rejected_claims,
# MAGIC     pending_claims,
# MAGIC     settled_claims,
# MAGIC     recorded_settled_amount,
# MAGIC     average_settlement_days
# MAGIC FROM insurance_dev.gold.claims_summary;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.78 – Query high-priority pending claims

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     claim_id,
# MAGIC     customer_id,
# MAGIC     claim_amount,
# MAGIC     pending_days,
# MAGIC     pending_aging_category,
# MAGIC     followup_rank
# MAGIC FROM insurance_dev.gold.claims_followup_priority
# MAGIC WHERE priority_level IN (1, 2)
# MAGIC ORDER BY currency, followup_rank;

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 24 – Historical claims snapshots
# MAGIC
# MAGIC
# MAGIC Step 53.79 – Prepare snapshot dataset

# COMMAND ----------

claims_snapshot_df = (
    claims_analytics_df

    .select(
        "claim_id",
        "policy_id",
        "customer_id",
        "agent_id",
        "product_id",
        "currency",
        "claim_status",
        "claim_amount",
        "approved_amount",
        "settled_amount",
        "pending_days",
        "pending_aging_category",
        "settlement_days",
        "reporting_date",
        "source_complete",
        "rule_version"
    )
)

validate_grain(
    claims_snapshot_df,

    ["claim_id", "reporting_date"],

    "Claims Snapshot"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.80 – Create historical snapshot table

# COMMAND ----------

if not spark.catalog.tableExists(snapshot_table):

    (
        claims_snapshot_df.write

        .format("delta")

        .saveAsTable(snapshot_table)
    )

    print("Claims snapshot table created")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.81 – Execute Delta MERGE

# COMMAND ----------

claims_snapshot_df.createOrReplaceTempView(
    "claims_snapshot_staging"
)

spark.sql(f"""

MERGE INTO {snapshot_table} t

USING claims_snapshot_staging s

ON t.claim_id = s.claim_id

AND t.reporting_date = s.reporting_date

WHEN MATCHED THEN UPDATE SET *

WHEN NOT MATCHED THEN INSERT *

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.82 – Validate snapshot history

# COMMAND ----------

claims_history_df = spark.table(
    snapshot_table
)

validate_grain(
    claims_history_df,

    ["claim_id", "reporting_date"],

    "Historical Claims Snapshot"
)

reconcile(
    claims_snapshot_df,

    claims_history_df.filter(
        F.col("reporting_date")
        == F.to_date(F.lit(reporting_date))
    ),

    "Current Claims Snapshot"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 25 – Claim status transition analysis
# MAGIC
# MAGIC
# MAGIC Step 53.83 – Define historical Window Function

# COMMAND ----------

claim_history_window = (

    Window

    .partitionBy("claim_id")

    .orderBy("reporting_date")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.84 – Retrieve previous status

# COMMAND ----------

claims_transition_df = (
    claims_history_df

    .withColumn(
        "previous_claim_status",

        F.lag("claim_status")
        .over(claim_history_window)
    )

    .withColumn(
        "previous_reporting_date",

        F.lag("reporting_date")
        .over(claim_history_window)
    )

    .withColumn(
        "previous_rule_version",

        F.lag("rule_version")
        .over(claim_history_window)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.85 – Classify status transitions

# COMMAND ----------

claims_transition_df = (
    claims_transition_df

    .withColumn(
        "claim_transition",

        F.when(
            F.col("previous_claim_status").isNull(),
            "FIRST_OBSERVATION"
        )

        .when(
            F.col("previous_rule_version")
            != F.col("rule_version"),

            "RULE_VERSION_CHANGED"
        )

        .when(
            F.col("previous_claim_status")
            == F.col("claim_status"),

            "UNCHANGED"
        )

        .when(
            (F.col("previous_claim_status") == "PENDING")

            & (F.col("claim_status") == "APPROVED"),

            "PENDING_TO_APPROVED"
        )

        .when(
            (F.col("previous_claim_status") == "PENDING")

            & (F.col("claim_status") == "REJECTED"),

            "PENDING_TO_REJECTED"
        )

        .when(
            (F.col("previous_claim_status") == "APPROVED")

            & (F.col("claim_status") == "SETTLED"),

            "APPROVED_TO_SETTLED"
        )

        .otherwise("OTHER_STATUS_CHANGE")
    )
)

display(claims_transition_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.86 – Generate transition KPIs

# COMMAND ----------

claims_transition_kpi_df = (
    claims_transition_df

    .groupBy(
        "reporting_date",
        "claim_transition",
        "currency"
    )

    .agg(
        F.countDistinct("claim_id")
        .alias("total_claims"),

        F.sum("claim_amount")
        .alias("requested_claim_amount")
    )
)

transition_target = (
    f"{catalog}.gold.claims_transition_kpis"
)

(
    claims_transition_kpi_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(transition_target)
)

reconcile(
    claims_transition_kpi_df,
    spark.table(transition_target),
    "Claim Transition KPIs"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.88 – Identify affected claims

# COMMAND ----------

affected_claims_df = spark.createDataFrame(
    [
        ("CL103",)
    ],

    ["claim_id"]
)

affected_claims_df = (
    affected_claims_df.distinct()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.89 – Recalculate affected claims

# COMMAND ----------

incremental_claims_df = (
    claims_analytics_df

    .join(
        affected_claims_df,
        "claim_id",
        "inner"
    )
)

validate_grain(
    incremental_claims_df,
    ["claim_id"],
    "Incremental Claims"
)

display(incremental_claims_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.90 – Validate incremental reporting date

# COMMAND ----------

existing_claims_df = spark.table(
    claims_target
)

invalid_target_date = (
    existing_claims_df

    .filter(
        F.col("reporting_date").isNull()

        | (
            F.col("reporting_date")
            != F.to_date(F.lit(reporting_date))
        )
    )

    .count()
)

if invalid_target_date > 0:

    raise RuntimeError(
        "Reporting date changed. "
        "Daily full refresh required."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.91 – Check removed claim keys

# COMMAND ----------

removed_claims_df = (
    existing_claims_df

    .join(
        affected_claims_df,
        "claim_id",
        "inner"
    )

    .select("claim_id")

    .join(
        incremental_claims_df.select("claim_id"),
        "claim_id",
        "left_anti"
    )
)

if removed_claims_df.count() > 0:

    raise RuntimeError(
        "Removed claim keys detected. "
        "Review source deletion or correction."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.92 – Execute incremental MERGE

# COMMAND ----------

incremental_claims_df.createOrReplaceTempView(
    "incremental_claims_staging"
)

spark.sql(f"""

MERGE INTO {claims_target} t

USING incremental_claims_staging s

ON t.claim_id = s.claim_id

WHEN MATCHED THEN UPDATE SET *

WHEN NOT MATCHED THEN INSERT *

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.93 – Validate incremental result

# COMMAND ----------

reconcile(
    claims_analytics_df,

    spark.table(claims_target),

    "Incremental Claims Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 28 – Idempotency testing
# MAGIC
# MAGIC
# MAGIC Step 53.96 – Capture current Delta version

# COMMAND ----------

previous_version = (
    spark.sql(
        f"DESCRIBE HISTORY {claims_target}"
    )

    .orderBy(
        F.desc("version")
    )

    .select("version")

    .first()[0]
)

print("Previous version:", previous_version)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.97 – Rerun the same MERGE
# MAGIC
# MAGIC
# MAGIC Execute Step 53.92 again without changing the source records or reporting date.
# MAGIC
# MAGIC
# MAGIC Step 53.98 – Compare Delta versions

# COMMAND ----------

before_df = (
    spark.read

    .option(
        "versionAsOf",
        previous_version
    )

    .table(claims_target)
)

after_df = spark.table(claims_target)

reconcile(
    before_df,
    after_df,
    "Claims Idempotency Test"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 29 – Audit logging
# MAGIC
# MAGIC
# MAGIC Step 53.99 – Create audit table

# COMMAND ----------

spark.sql(f"""

CREATE TABLE IF NOT EXISTS {audit_table} (

    run_id STRING,

    reporting_date DATE,

    source_claim_count BIGINT,

    target_claim_count BIGINT,

    unknown_status_count BIGINT,

    incomplete_settlement_count BIGINT,

    financial_review_count BIGINT,

    historical_fallback_count BIGINT,

    published_table_count BIGINT,

    processing_status STRING,

    execution_seconds DOUBLE,

    error_message STRING,

    execution_timestamp TIMESTAMP

)

USING DELTA

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.100 – Create reusable audit function

# COMMAND ----------

def write_claims_audit(
    status,
    source_count=None,
    target_count=None,
    unknown_count=None,
    incomplete_count=None,
    review_count=None,
    fallback_count=None,
    published_count=None,
    error_message=None
):

    execution_seconds = (
        datetime.now(timezone.utc)
        - start_time
    ).total_seconds()

    audit_df = spark.createDataFrame(

        [
            (
                run_id,
                reporting_date,
                source_count,
                target_count,
                unknown_count,
                incomplete_count,
                review_count,
                fallback_count,
                published_count,
                status,
                execution_seconds,
                error_message
            )
        ],

        """
        run_id STRING,
        reporting_date STRING,
        source_claim_count LONG,
        target_claim_count LONG,
        unknown_status_count LONG,
        incomplete_settlement_count LONG,
        financial_review_count LONG,
        historical_fallback_count LONG,
        published_table_count LONG,
        processing_status STRING,
        execution_seconds DOUBLE,
        error_message STRING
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

    (
        audit_df.write

        .format("delta")

        .mode("append")

        .saveAsTable(audit_table)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.101 – Calculate processing status

# COMMAND ----------

quality_metrics = quality_df.first()

processing_status = (

    "PARTIAL_SUCCESS"

    if (
        not source_complete

        or not claim_currency_verified

        or not settled_implies_approved

        or quality_metrics["unknown_status_count"] > 0

        or quality_metrics["incomplete_settlement_count"] > 0

        or quality_metrics["financial_review_count"] > 0

        or quality_metrics["historical_fallback_count"] > 0

        or quality_metrics["unknown_lookup_method_count"] > 0
    )

    else "SUCCESS"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.102 – Write audit record

# COMMAND ----------

write_claims_audit(

    status=processing_status,

    source_count=source_claim_count,

    target_count=target_claim_count,

    unknown_count=quality_metrics[
        "unknown_status_count"
    ],

    incomplete_count=quality_metrics[
        "incomplete_settlement_count"
    ],

    review_count=quality_metrics[
        "financial_review_count"
    ],

    fallback_count=quality_metrics[
        "historical_fallback_count"
    ],

    published_count=len(published_tables) + 1
)

print("Pipeline status:", processing_status)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.103 – Verify audit history

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.operations.claims_analytics_audit
# MAGIC ORDER BY execution_timestamp DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.105 – Special recovery: Step 41 Claims Fact unavailable

# COMMAND ----------

spark.sql(
    "SHOW TABLES IN insurance_dev.mart"
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Check the original source:

# COMMAND ----------

raw_claims_df = spark.table(
    "insurance_dev.bronze.claims_raw"
)

raw_claims_df.printSchema()

print(
    "Raw claims count:",
    raw_claims_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.106 – Special recovery: Missing customer or agent dimension

# COMMAND ----------

missing_customer_df = (
    claims_df

    .join(
        customer_df.select("customer_sk"),
        "customer_sk",
        "left_anti"
    )
)

missing_agent_df = (
    claims_df

    .join(
        agent_df.select("agent_sk"),
        "agent_sk",
        "left_anti"
    )
)

print(
    "Missing customer references:",
    missing_customer_df.count()
)

print(
    "Missing agent references:",
    missing_agent_df.count()
)

display(missing_customer_df)
display(missing_agent_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.107 – Special recovery: Missing settlement information

# COMMAND ----------

display(
    claims_analytics_df

    .filter(
        F.col("claim_status") == "SETTLED"
    )

    .select(
        "claim_id",
        "claim_amount",
        "approved_amount",
        "settled_amount",
        "settlement_date",
        "settlement_data_status"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 53.108 – Failure audit example

# COMMAND ----------

try:

    reconcile(
        claims_analytics_df,
        spark.table(claims_target),
        "Final Claims Verification"
    )

except Exception as e:

    write_claims_audit(
        status="FAILED",
        error_message=str(e)[:2000]
    )

    raise