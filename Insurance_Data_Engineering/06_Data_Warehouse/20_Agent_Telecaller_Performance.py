# Databricks notebook source
# MAGIC %md
# MAGIC Step 52.5 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.6 – Centralized configuration

# COMMAND ----------

catalog = "insurance_dev"

policy_fact = f"{catalog}.mart.fact_policy"
payment_fact = f"{catalog}.mart.fact_premium_payment"
activity_fact = f"{catalog}.mart.fact_telecaller_activity"

dim_agent = f"{catalog}.mart.dim_agent"
dim_customer = f"{catalog}.mart.dim_customer"
dim_product = f"{catalog}.mart.dim_product"
dim_telecaller = f"{catalog}.mart.dim_telecaller"
dim_date = f"{catalog}.mart.dim_date"

outstanding_table = f"{catalog}.gold.premium_outstanding"
lapse_table = f"{catalog}.gold.policy_lapse_risk"

agent_target = f"{catalog}.gold.agent_performance_summary"
telecaller_target = f"{catalog}.gold.telecaller_performance_summary"

agent_snapshot = (
    f"{catalog}.mart.fact_agent_performance_snapshot"
)

telecaller_snapshot = (
    f"{catalog}.mart.fact_telecaller_performance_snapshot"
)

audit_table = (
    f"{catalog}.operations.employee_performance_audit"
)

reporting_date = datetime.now(
    ZoneInfo("Asia/Singapore")
).date().isoformat()

run_id = str(uuid.uuid4())
start_time = datetime.now(timezone.utc)

reporting_currency = "SGD"
rule_version = "PRACTICE_V1"

high_active_ratio = 90.0
medium_active_ratio = 60.0
high_active_premium = 75000

minimum_outcome_coverage = 80.0
minimum_ranking_activities = 3

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.7 – Configure source completeness

# COMMAND ----------

policy_source_complete = False
activity_source_complete = False

activity_represents_call = False

payment_success_contract_verified = False
collection_source_complete = False
lapse_source_complete = False

attribution_contract_verified = False

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 3 – Source dependency validation
# MAGIC
# MAGIC
# MAGIC Step 52.8 – Validate mandatory tables

# COMMAND ----------

required_tables = [
    policy_fact,
    dim_agent,
    dim_customer,
    dim_product,
    dim_date
]

missing_tables = [
    table
    for table in required_tables
    if not spark.catalog.tableExists(table)
]

if missing_tables:

    raise RuntimeError(
        f"Missing mandatory tables: {missing_tables}"
    )

print("Mandatory source validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.9 – Validate optional tables

# COMMAND ----------

optional_tables = {
    "payment": payment_fact,
    "activity": activity_fact,
    "telecaller_dimension": dim_telecaller,
    "outstanding": outstanding_table,
    "lapse_risk": lapse_table
}

availability = {
    name: spark.catalog.tableExists(table)
    for name, table in optional_tables.items()
}

for name, available in availability.items():

    print(name, ":", available)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.10 – Read existing tables

# COMMAND ----------

policy_df = spark.table(policy_fact)
agent_df = spark.table(dim_agent)
customer_df = spark.table(dim_customer)
product_df = spark.table(dim_product)
date_df = spark.table(dim_date)

payment_df = (
    spark.table(payment_fact)
    if availability["payment"]
    else None
)

activity_df = (
    spark.table(activity_fact)
    if availability["activity"]
    else None
)

telecaller_df = (
    spark.table(dim_telecaller)
    if availability["telecaller_dimension"]
    else None
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.11 – Source profiling

# COMMAND ----------

datasets = {
    "Policy Fact": policy_df,
    "Agent Dimension": agent_df,
    "Customer Dimension": customer_df,
    "Product Dimension": product_df,
    "Date Dimension": date_df,
    "Payment Fact": payment_df,
    "Activity Fact": activity_df,
    "Telecaller Dimension": telecaller_df
}

for name, df in datasets.items():

    if df is not None:

        print("\nDataset:", name)
        print("Record count:", df.count())

        df.printSchema()

    else:

        print(name, ": UNAVAILABLE")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 4 – Reusable validation functions
# MAGIC
# MAGIC
# MAGIC Step 52.12 – Mandatory column validation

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
# MAGIC Step 52.13 – Grain validation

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
# MAGIC Step 52.14 – Optional column handling

# COMMAND ----------

def add_optional_columns(df, config):

    for column_name, data_type in config.items():

        if column_name not in df.columns:

            df = df.withColumn(
                column_name,
                F.lit(None).cast(data_type)
            )

            print("Unavailable:", column_name)

    return df

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.15 – Safe percentage calculation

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
# MAGIC Step 52.16 – Validate Policy Fact

# COMMAND ----------

validate_columns(
    policy_df,
    [
        "policy_id",
        "agent_sk",
        "customer_sk",
        "product_sk",
        "business_policy_status",
        "annual_premium",
        "currency"
    ],
    "Policy Fact"
)

policy_df = add_optional_columns(
    policy_df,
    {
        "start_date_sk": "long",
        "maturity_date_sk": "long"
    }
)

validate_grain(
    policy_df,
    ["policy_id"],
    "Policy Fact"
)

source_policy_count = policy_df.count()

if source_policy_count == 0:

    raise RuntimeError("Policy Fact is empty")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 5 – SCD Type 2 Agent Dimension
# MAGIC
# MAGIC
# MAGIC Step 52.17 – Validate Agent Dimension

# COMMAND ----------

validate_columns(
    agent_df,
    [
        "agent_sk",
        "agent_id",
        "agent_name",
        "is_active"
    ],
    "Agent Dimension"
)

agent_df = add_optional_columns(
    agent_df,
    {
        "branch": "string",
        "region": "string"
    }
)

validate_grain(
    agent_df,
    ["agent_sk"],
    "Historical Agent Dimension"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.18 – Prepare historical agent lookup

# COMMAND ----------

agent_history_lookup = (
    agent_df

    .select(
        "agent_sk",

        F.trim(
            F.col("agent_id").cast("string")
        ).alias("agent_id"),

        F.col("branch")
        .alias("historical_branch"),

        F.col("region")
        .alias("historical_region")
    )
)

display(agent_history_lookup)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.19 – Prepare current agent dimension

# COMMAND ----------

current_agent_df = (
    agent_df

    .filter(
        F.col("is_active") == True
    )

    .select(
        F.trim(
            F.col("agent_id").cast("string")
        ).alias("agent_id"),

        "agent_name",

        F.coalesce(
            F.col("branch"),
            F.lit("UNKNOWN_BRANCH")
        ).alias("current_branch"),

        F.coalesce(
            F.col("region"),
            F.lit("UNKNOWN_REGION")
        ).alias("current_region")
    )
)

validate_grain(
    current_agent_df,
    ["agent_id"],
    "Current Agent Dimension"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.20 – Understand historical vs current lookup

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 6 – Policy Fact enrichment
# MAGIC
# MAGIC
# MAGIC Step 52.21 – Prepare customer lookup

# COMMAND ----------

validate_columns(
    customer_df,
    ["customer_sk", "customer_id"],
    "Customer Dimension"
)

customer_lookup = (
    customer_df

    .select(
        "customer_sk",

        F.trim(
            F.col("customer_id").cast("string")
        ).alias("customer_id")
    )
)

validate_grain(
    customer_lookup,
    ["customer_sk"],
    "Customer Lookup"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.22 – Prepare product lookup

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

product_lookup = product_df.select(
    "product_sk",
    "product_id",
    "product_name"
)

validate_grain(
    product_lookup,
    ["product_sk"],
    "Product Lookup"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.23 – Join Policy Fact and Dimensions

# COMMAND ----------

policy_enriched_df = (
    policy_df

    .drop(
        "agent_id",
        "customer_id",
        "product_id",
        "product_name"
    )

    .join(
        agent_history_lookup,
        "agent_sk",
        "left"
    )

    .join(
        customer_lookup,
        "customer_sk",
        "left"
    )

    .join(
        product_lookup,
        "product_sk",
        "left"
    )

    .join(
        current_agent_df,
        "agent_id",
        "left"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.24 – Validate join count

# COMMAND ----------

after_join_count = policy_enriched_df.count()

if source_policy_count != after_join_count:

    raise RuntimeError(
        "Policy count changed after dimension joins"
    )

print("Before join:", source_policy_count)
print("After join:", after_join_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.25 – Referential integrity validation

# COMMAND ----------

invalid_policy_reference_df = (
    policy_enriched_df

    .filter(
        F.col("agent_id").isNull()
        | F.col("customer_id").isNull()
        | F.col("product_id").isNull()
    )
)

if invalid_policy_reference_df.count() > 0:

    display(invalid_policy_reference_df)

    raise RuntimeError(
        "Policy dimension lookup failed"
    )

print("Referential integrity successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.26 – Handle historical agents without current versions

# COMMAND ----------

policy_enriched_df = (
    policy_enriched_df

    .withColumn(
        "current_agent_available",
        F.col("agent_name").isNotNull()
    )

    .withColumn(
        "current_branch",

        F.coalesce(
            "current_branch",
            F.lit("UNKNOWN_CURRENT_BRANCH")
        )
    )

    .withColumn(
        "current_region",

        F.coalesce(
            "current_region",
            F.lit("UNKNOWN_CURRENT_REGION")
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 7 – Policy transformation
# MAGIC
# MAGIC
# MAGIC Step 52.27 – Standardize policy status

# COMMAND ----------

policy_enriched_df = (
    policy_enriched_df

    .withColumn(
        "raw_policy_status",
        F.col("business_policy_status")
    )

    .withColumn(
        "policy_status",

        F.upper(
            F.trim("business_policy_status")
        )
    )

    .withColumn(
        "policy_status",

        F.when(
            F.col("policy_status").isin(
                "ACTIVE",
                "LAPSED",
                "MATURED",
                "CANCELLED",
                "SURRENDERED",
                "PENDING"
            ),

            F.col("policy_status")

        ).otherwise("UNKNOWN")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.28 – Generate policy status indicators

# COMMAND ----------

policy_status_mapping = {
    "is_active_policy": "ACTIVE",
    "is_lapsed_policy": "LAPSED",
    "is_matured_policy": "MATURED",
    "is_unknown_policy": "UNKNOWN"
}

for column_name, status in policy_status_mapping.items():

    policy_enriched_df = (
        policy_enriched_df

        .withColumn(
            column_name,

            F.when(
                F.col("policy_status") == status,
                1
            ).otherwise(0)
        )
    )

policy_enriched_df = (
    policy_enriched_df

    .withColumn(
        "is_other_policy",

        F.when(
            F.col("policy_status").isin(
                "CANCELLED",
                "SURRENDERED",
                "PENDING"
            ),
            1
        ).otherwise(0)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.29 – Financial data validation

# COMMAND ----------

policy_enriched_df = (
    policy_enriched_df

    .withColumn(
        "annual_premium",

        F.expr(
            "try_cast(annual_premium AS DECIMAL(20,2))"
        )
    )

    .withColumn(
        "currency",

        F.upper(
            F.trim("currency")
        )
    )
)

invalid_financial_df = (
    policy_enriched_df

    .filter(
        F.col("annual_premium").isNull()

        | (F.col("annual_premium") < 0)

        | F.col("currency").isNull()

        | (~F.col("currency").rlike("^[A-Z]{3}$"))
    )
)

if invalid_financial_df.count() > 0:

    display(invalid_financial_df)

    raise RuntimeError(
        "Invalid policy financial information"
    )

print("Financial validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.30 – Generate active annual premium

# COMMAND ----------

policy_enriched_df = (
    policy_enriched_df

    .withColumn(
        "active_annual_premium",

        F.when(
            F.col("policy_status") == "ACTIVE",
            F.col("annual_premium")
        ).otherwise(
            F.lit(0).cast("decimal(20,2)")
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 8 – Agent KPI generation
# MAGIC
# MAGIC
# MAGIC Step 52.31 – Create reusable portfolio KPI function

# COMMAND ----------

def calculate_agent_kpis(df, keys):

    result = (
        df.groupBy(*keys)

        .agg(
            F.countDistinct("policy_id")
            .alias("total_policies"),

            F.countDistinct("customer_id")
            .alias("total_customers"),

            F.sum("is_active_policy")
            .alias("active_policies"),

            F.sum("is_lapsed_policy")
            .alias("lapsed_policies"),

            F.sum("is_matured_policy")
            .alias("matured_policies"),

            F.sum("is_unknown_policy")
            .alias("unknown_policies"),

            F.sum("is_other_policy")
            .alias("other_policies"),

            F.sum("annual_premium")
            .alias("total_annual_premium"),

            F.sum("active_annual_premium")
            .alias("active_annual_premium")
        )
    )

    return result

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.32 – Agent-wise aggregation

# COMMAND ----------

agent_kpi_df = calculate_agent_kpis(
    policy_enriched_df,
    ["agent_id", "currency"]
)

validate_grain(
    agent_kpi_df,
    ["agent_id", "currency"],
    "Agent Policy KPIs"
)

display(agent_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.33 – Prepare reporting population

# COMMAND ----------

agent_currency_keys = (
    agent_kpi_df

    .select(
        "agent_id",
        "currency"
    )
)

agents_without_policy_df = (
    current_agent_df

    .select("agent_id")

    .join(
        agent_currency_keys.select(
            "agent_id"
        ).distinct(),

        "agent_id",
        "left_anti"
    )

    .withColumn(
        "currency",
        F.lit(reporting_currency)
    )
)

agent_spine_df = (
    agent_currency_keys

    .unionByName(
        agents_without_policy_df
    )

    .distinct()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.34 – Preserve agents without policies

# COMMAND ----------

agent_performance_df = (
    agent_spine_df

    .join(
        agent_kpi_df,
        ["agent_id", "currency"],
        "left"
    )

    .join(
        current_agent_df,
        "agent_id",
        "left"
    )

    .withColumn(
        "policy_source_complete",
        F.lit(policy_source_complete)
    )

    .withColumn(
        "portfolio_data_status",

        F.when(
            F.col("total_policies").isNotNull()
            & F.lit(policy_source_complete),
            "AVAILABLE"
        )

        .when(
            F.col("total_policies").isNotNull(),
            "OBSERVED_PARTIAL_SOURCE"
        )

        .when(
            F.lit(policy_source_complete),
            "NO_PORTFOLIO"
        )

        .otherwise("SOURCE_COVERAGE_UNVERIFIED")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.35 – Handle verified zero portfolios

# COMMAND ----------

portfolio_metrics = [
    "total_policies",
    "total_customers",
    "active_policies",
    "lapsed_policies",
    "matured_policies",
    "unknown_policies",
    "other_policies",
    "total_annual_premium",
    "active_annual_premium"
]

if policy_source_complete:

    agent_performance_df = (
        agent_performance_df

        .fillna(
            0,
            subset=portfolio_metrics
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.36 – Calculate agent performance ratios

# COMMAND ----------

agent_performance_df = (
    agent_performance_df

    .withColumn(
        "active_policy_ratio",

        safe_percentage(
            F.col("active_policies"),
            F.col("total_policies")
        )
    )

    .withColumn(
        "lapsed_policy_ratio",

        safe_percentage(
            F.col("lapsed_policies"),
            F.col("total_policies")
        )
    )

    .withColumn(
        "average_active_annual_premium",

        F.when(
            F.col("active_policies") > 0,

            F.round(
                F.col("active_annual_premium")
                / F.col("active_policies"),
                2
            )
        )
    )
)

display(agent_performance_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 9 – Premium payment analysis
# MAGIC
# MAGIC
# MAGIC Step 52.37 – Understand the fact-to-fact join problem

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.38 – Validate Payment Fact

# COMMAND ----------

if payment_df is not None:

    validate_columns(
        payment_df,
        [
            "payment_id",
            "policy_id",
            "payment_amount",
            "currency"
        ],
        "Payment Fact"
    )

    validate_grain(
        payment_df,
        ["payment_id"],
        "Payment Fact"
    )

    payment_df = add_optional_columns(
        payment_df,
        {
            "payment_status": "string"
        }
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.39 – Standardize payment information

# COMMAND ----------

if payment_df is not None:

    payment_cleaned_df = (
        payment_df

        .withColumn(
            "payment_amount",

            F.expr(
                "try_cast(payment_amount AS DECIMAL(20,2))"
            )
        )

        .withColumn(
            "currency",

            F.upper(
                F.trim("currency")
            )
        )

        .withColumn(
            "payment_status",

            F.upper(
                F.trim("payment_status")
            )
        )
    )

    payment_cleaned_df = (
        payment_cleaned_df

        .withColumn(
            "payment_status",

            F.when(
                F.col("payment_status").isin(
                    "SUCCESS",
                    "SUCCESSFUL"
                ),
                "SUCCESS"
            )

            .when(
                F.col("payment_status").isin(
                    "FAILED",
                    "PENDING",
                    "REFUNDED"
                ),

                F.col("payment_status")
            )

            .when(
                F.col("payment_status").isNull()
                & F.lit(payment_success_contract_verified),
                "SUCCESS"
            )

            .otherwise("UNKNOWN")
        )
    )

    invalid_payments = payment_cleaned_df.filter(
        F.col("payment_amount").isNull()
        | (F.col("payment_amount") < 0)
        | F.col("currency").isNull()
        | (~F.col("currency").rlike("^[A-Z]{3}$"))
    )

    if invalid_payments.count() > 0:

        raise RuntimeError(
            "Invalid payment amount or currency"
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.40 – Pre-aggregate premium payments

# COMMAND ----------

if payment_df is not None:

    payment_agg_df = (
        payment_cleaned_df

        .groupBy(
            "policy_id",
            "currency"
        )

        .agg(
            F.count("*")
            .alias("payment_transactions"),

            F.sum("payment_amount")
            .alias("recorded_payment_amount"),

            F.sum(
                F.when(
                    F.col("payment_status") == "SUCCESS",
                    F.col("payment_amount")
                )
            ).alias("confirmed_success_amount"),

            F.sum(
                F.when(
                    F.col("payment_status") == "UNKNOWN",
                    1
                ).otherwise(0)
            ).alias("unknown_payment_count")
        )
    )

    validate_grain(
        payment_agg_df,
        ["policy_id", "currency"],
        "Aggregated Premium Payments"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.41 – Join payment aggregation with Policy Fact

# COMMAND ----------

policy_payment_df = None

if payment_df is not None:

    policy_payment_df = (
        policy_enriched_df

        .join(
            payment_agg_df,
            ["policy_id", "currency"],
            "left"
        )
    )

    assert (
        policy_payment_df.count()
        == source_policy_count
    )

    unmatched_payment_df = (
        payment_agg_df

        .join(
            policy_enriched_df.select(
                "policy_id",
                "currency"
            ),

            ["policy_id", "currency"],
            "left_anti"
        )
    )

    print(
        "Unmatched payment groups:",
        unmatched_payment_df.count()
    )

    display(unmatched_payment_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.42 – Generate agent payment KPIs

# COMMAND ----------

agent_payment_df = None

if policy_payment_df is not None:

    agent_payment_df = (
        policy_payment_df

        .groupBy(
            "agent_id",
            "currency"
        )

        .agg(
            F.sum("payment_transactions")
            .alias("recorded_payment_transactions"),

            F.sum("recorded_payment_amount")
            .alias("recorded_payment_amount"),

            F.sum("confirmed_success_amount")
            .alias("confirmed_success_amount"),

            F.sum("unknown_payment_count")
            .alias("unknown_payment_count")
        )
    )

    display(agent_payment_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 10 – Premium collection and outstanding KPIs
# MAGIC
# MAGIC
# MAGIC Step 52.43 – Read existing Step 48 Gold table

# COMMAND ----------

agent_collection_df = None

if availability["outstanding"]:

    outstanding_df = spark.table(
        outstanding_table
    )

    outstanding_df.printSchema()

    display(outstanding_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.44 – Validate collection dependencies

# COMMAND ----------

collection_columns = [
    "schedule_id",
    "policy_id",
    "currency",
    "reporting_date",
    "due_date",
    "due_premium",
    "due_applied_collection",
    "outstanding_amount",
    "overdue_amount",
    "collection_is_verified"
]

collection_ready = (
    availability["outstanding"]

    and all(
        c in outstanding_df.columns
        for c in collection_columns
    )
)

print("Collection dataset ready:", collection_ready)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.45 – Prepare reporting-date outstanding records

# COMMAND ----------

if collection_ready:

    collection_base_df = (
        outstanding_df

        .filter(
            F.col("reporting_date")
            == F.to_date(F.lit(reporting_date))
        )
    )

    if collection_base_df.count() == 0:

        collection_ready = False

        print(
            "Outstanding reporting date mismatch. "
            "Refresh Step 48."
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.46 – Validate and attribute installment records

# COMMAND ----------

if collection_ready:

    validate_grain(
        collection_base_df,
        ["schedule_id"],
        "Outstanding Installments"
    )

    policy_agent_lookup = (
        policy_enriched_df

        .select(
            "policy_id",
            "currency",
            "agent_id"
        )
    )

    collection_base_df = (
        collection_base_df

        .drop("agent_id")

        .join(
            policy_agent_lookup,
            ["policy_id", "currency"],
            "left"
        )
    )

    if collection_base_df.filter(
        F.col("agent_id").isNull()
    ).count() > 0:

        collection_ready = False

        print("Collection attribution requires recovery")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.47 – Aggregate verified collection metrics

# COMMAND ----------

if collection_ready:

    agent_collection_df = (
        collection_base_df

        .groupBy(
            "agent_id",
            "currency"
        )

        .agg(
            F.sum("due_premium")
            .alias("total_due_premium"),

            F.sum(
                F.when(
                    F.col("collection_is_verified") == True,

                    F.col("due_applied_collection")
                )
            ).alias("known_due_collection"),

            F.sum(
                F.when(
                    F.col("collection_is_verified") == True,

                    F.col("outstanding_amount")
                )
            ).alias("known_outstanding_amount"),

            F.sum(
                F.when(
                    F.col("collection_is_verified") == True,

                    F.col("overdue_amount")
                )
            ).alias("known_overdue_amount"),

            F.sum(
                F.when(
                    (
                        F.col("due_date")
                        <= F.to_date(F.lit(reporting_date))
                    )

                    & (
                        ~F.coalesce(
                            F.col("collection_is_verified"),
                            F.lit(False)
                        )

                        | F.col(
                            "due_applied_collection"
                        ).isNull()
                    ),

                    1
                ).otherwise(0)

            ).alias("unknown_due_installments")
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.48 – Calculate collection rate

# COMMAND ----------

if agent_collection_df is not None:

    agent_collection_df = (
        agent_collection_df

        .withColumn(
            "premium_collection_rate",

            F.when(
                (
                    F.col("unknown_due_installments")
                    == 0
                )

                & F.lit(collection_source_complete),

                safe_percentage(
                    F.col("known_due_collection"),
                    F.col("total_due_premium")
                )
            )
        )
    )

    display(agent_collection_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 11 – Agent-wise lapse risk analysis
# MAGIC
# MAGIC
# MAGIC Step 52.49 – Read Step 49 lapse risk dataset

# COMMAND ----------

agent_lapse_df = None

if availability["lapse_risk"]:

    lapse_df = spark.table(lapse_table)

    lapse_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.50 – Validate risk columns

# COMMAND ----------

risk_columns = [
    "policy_id",
    "reporting_date",
    "risk_category"
]

risk_ready = (
    availability["lapse_risk"]

    and all(
        c in lapse_df.columns
        for c in risk_columns
    )
)

print("Lapse risk dataset ready:", risk_ready)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.51 – Generate agent lapse risk KPIs

# COMMAND ----------

if risk_ready:

    risk_lookup = (
        lapse_df

        .filter(
            F.col("reporting_date")
            == F.to_date(F.lit(reporting_date))
        )

        .select(
            "policy_id",
            "risk_category"
        )
    )

    validate_grain(
        risk_lookup,
        ["policy_id"],
        "Policy Lapse Risk"
    )

    agent_risk_base_df = (
        policy_enriched_df

        .filter(
            F.col("policy_status") == "ACTIVE"
        )

        .join(
            risk_lookup,
            "policy_id",
            "left"
        )
    )

    agent_lapse_df = (
        agent_risk_base_df

        .groupBy(
            "agent_id",
            "currency"
        )

        .agg(
            F.count("*")
            .alias("active_risk_population"),

            F.sum(
                F.when(
                    F.col("risk_category").isin(
                        "LOW",
                        "MEDIUM",
                        "HIGH",
                        "CRITICAL",
                        "NO_RISK"
                    ),
                    1
                ).otherwise(0)
            ).alias("assessed_active_policies"),

            F.sum(
                F.when(
                    F.col("risk_category").isin(
                        "HIGH",
                        "CRITICAL"
                    ),
                    1
                ).otherwise(0)
            ).alias("high_priority_policies"),

            F.sum(
                F.when(
                    F.col("risk_category").isin(
                        "LOW",
                        "MEDIUM",
                        "HIGH",
                        "CRITICAL"
                    ),

                    F.col("annual_premium")
                ).otherwise(0)

            ).alias("known_annual_premium_at_risk")
        )
    )

    agent_lapse_df = (
        agent_lapse_df

        .withColumn(
            "risk_assessment_coverage_pct",

            safe_percentage(
                F.col("assessed_active_policies"),
                F.col("active_risk_population")
            )
        )
    )

    display(agent_lapse_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 12 – Agent-wise policy maturity
# MAGIC
# MAGIC
# MAGIC Step 52.52 – Prepare maturity date lookup

# COMMAND ----------

validate_columns(
    date_df,
    ["date_sk", "full_date"],
    "Date Dimension"
)

maturity_lookup = (
    date_df

    .select(
        F.col("date_sk")
        .alias("maturity_date_sk"),

        F.to_date("full_date")
        .alias("maturity_date")
    )
)

validate_grain(
    maturity_lookup,
    ["maturity_date_sk"],
    "Maturity Date Lookup"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.53 – Calculate remaining maturity days

# COMMAND ----------

policy_maturity_df = (
    policy_enriched_df

    .drop("maturity_date")

    .join(
        maturity_lookup,
        "maturity_date_sk",
        "left"
    )

    .withColumn(
        "remaining_maturity_days",

        F.datediff(
            F.col("maturity_date"),
            F.to_date(F.lit(reporting_date))
        )
    )
)

assert (
    policy_maturity_df.count()
    == source_policy_count
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.54 – Calculate upcoming maturity KPIs

# COMMAND ----------

agent_maturity_df = (
    policy_maturity_df

    .groupBy(
        "agent_id",
        "currency"
    )

    .agg(
        F.sum(
            F.when(
                (F.col("policy_status") == "ACTIVE")

                & F.col(
                    "remaining_maturity_days"
                ).between(0, 30),

                1
            ).otherwise(0)

        ).alias("known_maturity_next_30_days"),

        F.sum(
            F.when(
                (F.col("policy_status") == "ACTIVE")

                & F.col(
                    "remaining_maturity_days"
                ).between(0, 90),

                1
            ).otherwise(0)

        ).alias("known_maturity_next_90_days"),

        F.sum(
            F.when(
                (F.col("policy_status") == "ACTIVE")

                & F.col("maturity_date").isNull(),

                1
            ).otherwise(0)

        ).alias("missing_maturity_dates")
    )
)

display(agent_maturity_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 13 – Final Agent Performance Dataset
# MAGIC
# MAGIC
# MAGIC Step 52.55 – Combine agent business KPIs

# COMMAND ----------

optional_agent_metrics = {
    "payment": agent_payment_df,
    "collection": agent_collection_df,
    "lapse": agent_lapse_df,
    "maturity": agent_maturity_df
}

agent_before_count = agent_performance_df.count()

for name, metric_df in optional_agent_metrics.items():

    if metric_df is not None:

        validate_grain(
            metric_df,
            ["agent_id", "currency"],
            name
        )

        agent_performance_df = (
            agent_performance_df

            .join(
                metric_df,
                ["agent_id", "currency"],
                "left"
            )
        )

        if (
            agent_performance_df.count()
            != agent_before_count
        ):

            raise RuntimeError(
                f"Join fan-out detected: {name}"
            )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.56 – Preserve unavailable metrics

# COMMAND ----------

agent_performance_df = add_optional_columns(
    agent_performance_df,
    {
        "recorded_payment_amount": "decimal(30,2)",
        "premium_collection_rate": "double",
        "known_outstanding_amount": "decimal(30,2)",
        "known_overdue_amount": "decimal(30,2)",
        "high_priority_policies": "long",
        "known_annual_premium_at_risk": "decimal(30,2)",
        "risk_assessment_coverage_pct": "double"
    }
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.57 – Generate agent performance category

# COMMAND ----------

agent_performance_df = (
    agent_performance_df

    .withColumn(
        "performance_category",

        F.when(
            ~F.lit(policy_source_complete),
            "UNASSESSED"
        )

        .when(
            F.col("total_policies") == 0,
            "NO_PORTFOLIO"
        )

        .when(
            F.col("total_policies").isNull()

            | (F.col("unknown_policies") > 0)

            | F.col("active_annual_premium").isNull(),

            "UNASSESSED"
        )

        .when(
            F.col("currency") != reporting_currency,
            "CURRENCY_RULE_UNAVAILABLE"
        )

        .when(
            (
                F.col("active_policy_ratio")
                >= high_active_ratio
            )

            & (
                F.col("active_annual_premium")
                >= high_active_premium
            ),

            "HIGH_PERFORMANCE"
        )

        .when(
            F.col("active_policy_ratio")
            >= medium_active_ratio,

            "MEDIUM_PERFORMANCE"
        )

        .otherwise("NEEDS_REVIEW")
    )

    .withColumn(
        "reporting_date",
        F.to_date(F.lit(reporting_date))
    )

    .withColumn(
        "rule_version",
        F.lit(rule_version)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 14 – Branch, region and product performance
# MAGIC
# MAGIC
# MAGIC Step 52.58 – Branch-wise KPIs

# COMMAND ----------

agent_branch_df = calculate_agent_kpis(
    policy_enriched_df,
    ["current_branch", "currency"]
)

display(agent_branch_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.59 – Region-wise KPIs

# COMMAND ----------

agent_region_df = calculate_agent_kpis(
    policy_enriched_df,
    ["current_region", "currency"]
)

display(agent_region_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.60 – Product-wise agent KPIs

# COMMAND ----------

agent_product_df = calculate_agent_kpis(
    policy_enriched_df,
    [
        "agent_id",
        "product_id",
        "currency"
    ]
)

display(agent_product_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 15 – Agent performance ranking
# MAGIC
# MAGIC
# MAGIC Step 52.61 – Prepare eligible agents

# COMMAND ----------

rankable_agent_df = (
    agent_performance_df

    .filter(
        F.lit(policy_source_complete)

        & (F.col("total_policies") > 0)

        & (F.col("unknown_policies") == 0)

        & F.col("active_annual_premium").isNotNull()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.62 – Define Window Function

# COMMAND ----------

agent_rank_window = (

    Window

    .partitionBy(
        "currency",
        "reporting_date"
    )

    .orderBy(
        F.col(
            "active_annual_premium"
        ).desc()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.63 – Generate agent ranking

# COMMAND ----------

agent_ranking_df = (
    rankable_agent_df

    .withColumn(
        "premium_performance_rank",

        F.dense_rank()
        .over(agent_rank_window)
    )
)

display(
    agent_ranking_df.orderBy(
        "currency",
        "premium_performance_rank"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 16 – Telecaller Fact implementation
# MAGIC
# MAGIC
# MAGIC Step 52.64 – Validate telecaller source availability

# COMMAND ----------

telecaller_ready = (
    activity_df is not None
    and telecaller_df is not None
)

print("Telecaller analytics ready:", telecaller_ready)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.65 – Validate activity columns

# COMMAND ----------

if telecaller_ready:

    validate_columns(
        activity_df,
        [
            "activity_id",
            "telecaller_id"
        ],
        "Telecaller Activity Fact"
    )

    activity_df = add_optional_columns(
        activity_df,
        {
            "outcome": "string",
            "call_duration_seconds": "double",
            "call_date_sk": "long",
            "campaign_id": "string",
            "customer_id": "string"
        }
    )

    validate_grain(
        activity_df,
        ["activity_id"],
        "Telecaller Activity"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.66 – Prepare Telecaller Dimension

# COMMAND ----------

if telecaller_ready:

    validate_columns(
        telecaller_df,
        [
            "telecaller_id",
            "telecaller_name"
        ],
        "Telecaller Dimension"
    )

    telecaller_lookup = (
        telecaller_df

        .select(
            F.trim(
                F.col("telecaller_id").cast("string")
            ).alias("telecaller_id"),

            "telecaller_name"
        )
    )

    validate_grain(
        telecaller_lookup,
        ["telecaller_id"],
        "Telecaller Dimension"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.67 – Standardize activity outcomes

# COMMAND ----------

if telecaller_ready:

    activity_cleaned_df = (
        activity_df

        .withColumn(
            "telecaller_id",

            F.trim(
                F.col("telecaller_id").cast("string")
            )
        )

        .withColumn(
            "raw_outcome",
            F.col("outcome")
        )

        .withColumn(
            "outcome",

            F.upper(
                F.trim("outcome")
            )
        )

        .withColumn(
            "outcome",

            F.when(
                F.col("outcome").isin(
                    "INTERESTED",
                    "NOT_INTERESTED",
                    "FOLLOW_UP",
                    "CONVERTED",
                    "NO_ANSWER"
                ),

                F.col("outcome")

            ).otherwise("UNKNOWN")
        )
    )

    display(
        activity_cleaned_df

        .groupBy(
            "raw_outcome",
            "outcome"
        )

        .count()
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.68 – Validate telecaller relationships

# COMMAND ----------

if telecaller_ready:

    unmatched_telecaller_df = (
        activity_cleaned_df

        .join(
            telecaller_lookup.select(
                "telecaller_id"
            ),

            "telecaller_id",
            "left_anti"
        )
    )

    if unmatched_telecaller_df.count() > 0:

        display(unmatched_telecaller_df)

        raise RuntimeError(
            "Telecaller dimension lookup failed"
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.69 – Generate outcome indicators

# COMMAND ----------

if telecaller_ready:

    outcome_mapping = {
        "is_interested": "INTERESTED",
        "is_not_interested": "NOT_INTERESTED",
        "is_follow_up": "FOLLOW_UP",
        "is_converted_outcome": "CONVERTED",
        "is_no_answer": "NO_ANSWER",
        "is_unknown": "UNKNOWN"
    }

    for column_name, outcome in outcome_mapping.items():

        activity_cleaned_df = (
            activity_cleaned_df

            .withColumn(
                column_name,

                F.when(
                    F.col("outcome") == outcome,
                    1
                ).otherwise(0)
            )
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 17 – Call duration analysis
# MAGIC
# MAGIC
# MAGIC Step 52.70 – Validate call duration

# COMMAND ----------

if telecaller_ready:

    activity_cleaned_df = (
        activity_cleaned_df

        .withColumn(
            "duration_seconds",

            F.expr(
                "try_cast(call_duration_seconds AS DOUBLE)"
            )
        )

        .withColumn(
            "valid_duration_seconds",

            F.when(
                F.col("duration_seconds").isNotNull()

                & (~F.isnan("duration_seconds"))

                & (F.col("duration_seconds") >= 0)

                & (
                    F.col("duration_seconds")
                    < float("inf")
                ),

                F.col("duration_seconds")
            )
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.71 – Calculate telecaller KPIs

# COMMAND ----------

if telecaller_ready:

    telecaller_kpi_df = (
        activity_cleaned_df

        .groupBy("telecaller_id")

        .agg(
            F.count("*")
            .alias("total_activities"),

            F.sum("is_interested")
            .alias("interested_activities"),

            F.sum("is_not_interested")
            .alias("not_interested_activities"),

            F.sum("is_follow_up")
            .alias("follow_up_activities"),

            F.sum("is_converted_outcome")
            .alias("reported_converted_outcomes"),

            F.sum("is_no_answer")
            .alias("no_answer_activities"),

            F.sum("is_unknown")
            .alias("unknown_activities"),

            F.count("valid_duration_seconds")
            .alias("valid_duration_count"),

            F.avg("valid_duration_seconds")
            .alias("average_duration_seconds"),

            F.sum("valid_duration_seconds")
            .alias("recorded_duration_seconds")
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 18 – Telecaller performance calculation
# MAGIC
# MAGIC
# MAGIC Step 52.72 – Preserve telecallers without activities

# COMMAND ----------

telecaller_performance_df = None

if telecaller_ready:

    telecaller_performance_df = (
        telecaller_lookup

        .join(
            telecaller_kpi_df,
            "telecaller_id",
            "left"
        )
    )

    activity_count_columns = [
        "total_activities",
        "interested_activities",
        "not_interested_activities",
        "follow_up_activities",
        "reported_converted_outcomes",
        "no_answer_activities",
        "unknown_activities",
        "valid_duration_count"
    ]

    if activity_source_complete:

        telecaller_performance_df = (
            telecaller_performance_df

            .fillna(
                0,
                subset=activity_count_columns
            )
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.73 – Generate known outcomes

# COMMAND ----------

if telecaller_ready:

    telecaller_performance_df = (
        telecaller_performance_df

        .withColumn(
            "known_outcomes",

            F.col("total_activities")
            - F.col("unknown_activities")
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.74 – Calculate interest and follow-up rates

# COMMAND ----------

if telecaller_ready:

    telecaller_performance_df = (
        telecaller_performance_df

        .withColumn(
            "observed_interest_rate",

            F.when(
                F.col("known_outcomes") > 0,

                safe_percentage(
                    F.col("interested_activities"),
                    F.col("total_activities")
                )
            )
        )

        .withColumn(
            "known_outcome_interest_rate",

            safe_percentage(
                F.col("interested_activities"),
                F.col("known_outcomes")
            )
        )

        .withColumn(
            "outcome_coverage_pct",

            safe_percentage(
                F.col("known_outcomes"),
                F.col("total_activities")
            )
        )

        .withColumn(
            "follow_up_rate",

            F.when(
                F.col("known_outcomes") > 0,

                safe_percentage(
                    F.col("follow_up_activities"),
                    F.col("total_activities")
                )
            )
        )

        .withColumn(
            "duration_coverage_pct",

            safe_percentage(
                F.col("valid_duration_count"),
                F.col("total_activities")
            )
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.75 – Generate verified call count

# COMMAND ----------

if telecaller_ready:

    telecaller_performance_df = (
        telecaller_performance_df

        .withColumn(
            "total_calls",

            F.when(
                F.lit(activity_represents_call),
                F.col("total_activities")
            )
        )

        .withColumn(
            "reporting_date",
            F.to_date(F.lit(reporting_date))
        )

        .withColumn(
            "rule_version",
            F.lit(rule_version)
        )
    )

    display(telecaller_performance_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 19 – Telecaller performance classification
# MAGIC
# MAGIC
# MAGIC Step 52.76 – Apply business rules

# COMMAND ----------

if telecaller_ready:

    telecaller_performance_df = (
        telecaller_performance_df

        .withColumn(
            "performance_category",

            F.when(
                ~F.lit(activity_source_complete),
                "UNASSESSED"
            )

            .when(
                F.col("total_activities") == 0,
                "NO_ACTIVITY"
            )

            .when(
                F.col("total_activities").isNull(),
                "UNASSESSED"
            )

            .when(
                F.col("total_activities")
                < minimum_ranking_activities,

                "INSUFFICIENT_SAMPLE"
            )

            .when(
                F.col("outcome_coverage_pct")
                < minimum_outcome_coverage,

                "INSUFFICIENT_COVERAGE"
            )

            .when(
                F.col("known_outcome_interest_rate") >= 50,
                "HIGH_INTEREST_RATE"
            )

            .when(
                F.col("known_outcome_interest_rate") >= 30,
                "MEDIUM_INTEREST_RATE"
            )

            .otherwise("LOW_INTEREST_RATE")
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.77 – Telecaller ranking

# COMMAND ----------

telecaller_ranking_df = None

if telecaller_ready:

    telecaller_rank_window = (

        Window

        .partitionBy("reporting_date")

        .orderBy(
            F.col(
                "known_outcome_interest_rate"
            ).desc()
        )
    )

    telecaller_ranking_df = (
        telecaller_performance_df

        .filter(
            F.lit(activity_source_complete)

            & (
                F.col("total_activities")
                >= minimum_ranking_activities
            )

            & (
                F.col("outcome_coverage_pct")
                >= minimum_outcome_coverage
            )

            & F.col(
                "known_outcome_interest_rate"
            ).isNotNull()
        )

        .withColumn(
            "interest_rate_rank",

            F.dense_rank()
            .over(telecaller_rank_window)
        )
    )

    display(telecaller_ranking_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 20 – Telecaller campaign attribution
# MAGIC
# MAGIC
# MAGIC Step 52.78 – Validate campaign attribution

# COMMAND ----------

campaign_attribution_ready = False

if telecaller_ready:

    campaign_attribution_ready = (
        attribution_contract_verified

        and activity_cleaned_df.filter(
            F.col("campaign_id").isNotNull()

            & F.col("customer_id").isNotNull()

            & (
                F.trim(
                    F.col("campaign_id").cast("string")
                ) != ""
            )

            & (
                F.trim(
                    F.col("customer_id").cast("string")
                ) != ""
            )
        ).count() > 0
    )

print(
    "Campaign attribution available:",
    campaign_attribution_ready
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.79 – Generate telecaller outcome distribution

# COMMAND ----------

telecaller_outcome_df = None

if telecaller_ready:

    telecaller_outcome_df = (
        activity_cleaned_df

        .groupBy(
            "telecaller_id",
            "outcome"
        )

        .agg(
            F.count("*")
            .alias("activity_count")
        )
    )

    display(telecaller_outcome_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 21 – Monthly performance analysis
# MAGIC
# MAGIC
# MAGIC Step 52.80 – Generate policy-start month

# COMMAND ----------

start_date_lookup = (
    date_df

    .select(
        F.col("date_sk")
        .alias("start_date_sk"),

        F.to_date("full_date")
        .alias("policy_start_date")
    )
)

validate_grain(
    start_date_lookup,
    ["start_date_sk"],
    "Policy Start Date Lookup"
)

monthly_policy_base_df = (
    policy_enriched_df

    .drop("policy_start_date")

    .join(
        start_date_lookup,
        "start_date_sk",
        "left"
    )

    .filter(
        F.col("policy_start_date")
        <= F.to_date(F.lit(reporting_date))
    )

    .withColumn(
        "policy_start_month",

        F.trunc(
            "policy_start_date",
            "month"
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.81 – Monthly agent performance

# COMMAND ----------

monthly_agent_df = (
    monthly_policy_base_df

    .groupBy(
        "agent_id",
        "currency",
        "policy_start_month"
    )

    .agg(
        F.countDistinct("policy_id")
        .alias("available_policy_count"),

        F.sum("annual_premium")
        .alias("current_annual_premium"),

        F.sum("active_annual_premium")
        .alias("current_active_annual_premium")
    )
)

display(monthly_agent_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.82 – Monthly telecaller performance

# COMMAND ----------

monthly_telecaller_df = None

if telecaller_ready:

    call_date_lookup = (
        date_df

        .select(
            F.col("date_sk")
            .alias("call_date_sk"),

            F.to_date("full_date")
            .alias("call_date")
        )
    )

    validate_grain(
        call_date_lookup,
        ["call_date_sk"],
        "Call Date Lookup"
    )

    monthly_telecaller_df = (
        activity_cleaned_df

        .drop("call_date")

        .join(
            call_date_lookup,
            "call_date_sk",
            "left"
        )

        .filter(
            F.col("call_date")
            <= F.to_date(F.lit(reporting_date))
        )

        .withColumn(
            "activity_month",

            F.trunc(
                "call_date",
                "month"
            )
        )

        .groupBy(
            "telecaller_id",
            "activity_month"
        )

        .agg(
            F.count("*")
            .alias("total_activities"),

            F.sum("is_interested")
            .alias("interested_activities"),

            F.sum("is_follow_up")
            .alias("follow_up_activities")
        )
    )

    display(monthly_telecaller_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 22 – Expected business dashboard
# MAGIC
# MAGIC
# MAGIC Step 52.83 – Agent performance dashboard

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.84 – Telecaller performance dashboard

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 23 – Data quality and reconciliation
# MAGIC
# MAGIC
# MAGIC Step 52.85 – Create reusable reconciliation function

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
# MAGIC Step 52.86 – Validate policy status totals

# COMMAND ----------

invalid_agent_kpi_df = (
    agent_performance_df

    .filter(
        F.col("total_policies").isNotNull()

        & (
            F.col("total_policies")

            != (
                F.col("active_policies")
                + F.col("lapsed_policies")
                + F.col("matured_policies")
                + F.col("unknown_policies")
                + F.col("other_policies")
            )
        )
    )
)

if invalid_agent_kpi_df.count() > 0:

    raise RuntimeError(
        "Agent policy status reconciliation failed"
    )

print("Policy status reconciliation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.87 – Validate source and target policy counts

# COMMAND ----------

target_policy_count = (
    agent_performance_df

    .agg(
        F.sum("total_policies")
        .alias("total")
    )

    .first()["total"]
)

if source_policy_count != target_policy_count:

    raise RuntimeError(
        "Source and target policy count mismatch"
    )

print("Source policies:", source_policy_count)
print("Target policies:", target_policy_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.88 – Financial reconciliation by currency

# COMMAND ----------

source_financial_df = (
    policy_enriched_df

    .groupBy("currency")

    .agg(
        F.sum("annual_premium")
        .alias("total_annual_premium"),

        F.sum("active_annual_premium")
        .alias("active_annual_premium")
    )
)

target_financial_df = (
    agent_performance_df

    .filter(
        F.col("total_policies") > 0
    )

    .groupBy("currency")

    .agg(
        F.sum("total_annual_premium")
        .alias("total_annual_premium"),

        F.sum("active_annual_premium")
        .alias("active_annual_premium")
    )
)

reconcile(
    source_financial_df,
    target_financial_df,
    "Agent Financial Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.89 – Validate telecaller counts

# COMMAND ----------

if telecaller_ready:

    source_activity_count = (
        activity_cleaned_df.count()
    )

    target_activity_count = (
        telecaller_performance_df

        .agg(
            F.sum("total_activities")
            .alias("total")
        )

        .first()["total"]
    )

    if source_activity_count != (
        target_activity_count or 0
    ):

        raise RuntimeError(
            "Telecaller activity reconciliation failed"
        )

    invalid_outcomes_df = (
        telecaller_performance_df

        .filter(
            F.col("total_activities")

            != (
                F.col("interested_activities")
                + F.col("not_interested_activities")
                + F.col("follow_up_activities")
                + F.col("reported_converted_outcomes")
                + F.col("no_answer_activities")
                + F.col("unknown_activities")
            )
        )
    )

    if invalid_outcomes_df.count() > 0:

        raise RuntimeError(
            "Telecaller outcome reconciliation failed"
        )

    print("Telecaller reconciliation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.90 – Final grain validation

# COMMAND ----------

validate_grain(
    agent_performance_df,
    ["agent_id", "currency"],
    "Agent Performance Summary"
)

validate_grain(
    agent_branch_df,
    ["current_branch", "currency"],
    "Agent Branch KPIs"
)

validate_grain(
    agent_region_df,
    ["current_region", "currency"],
    "Agent Region KPIs"
)

validate_grain(
    agent_product_df,
    ["agent_id", "product_id", "currency"],
    "Agent Product KPIs"
)

if telecaller_ready:

    validate_grain(
        telecaller_performance_df,
        ["telecaller_id"],
        "Telecaller Performance Summary"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.91 – Generate data quality report

# COMMAND ----------

quality_rows = [
    (
        "POLICY_SOURCE_COMPLETE",
        str(policy_source_complete)
    ),

    (
        "ACTIVITY_SOURCE_COMPLETE",
        str(activity_source_complete)
    ),

    (
        "COLLECTION_DATASET_READY",
        str(collection_ready)
    ),

    (
        "LAPSE_DATASET_READY",
        str(risk_ready)
    ),

    (
        "TELECALLER_DATASET_READY",
        str(telecaller_ready)
    ),

    (
        "CAMPAIGN_ATTRIBUTION_READY",
        str(campaign_attribution_ready)
    )
]

employee_quality_df = (
    spark.createDataFrame(
        quality_rows,
        ["quality_check", "result"]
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

display(employee_quality_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 24 – Gold Layer publication
# MAGIC
# MAGIC
# MAGIC Step 52.92 – Configure output tables

# COMMAND ----------

gold_outputs = {

    "agent_performance_summary":
        agent_performance_df,

    "agent_branch_kpis":
        agent_branch_df,

    "agent_region_kpis":
        agent_region_df,

    "agent_product_kpis":
        agent_product_df,

    "agent_performance_ranking":
        agent_ranking_df,

    "agent_maturity_kpis":
        agent_maturity_df,

    "agent_employee_collection_kpis":
        agent_collection_df,

    "agent_employee_lapse_risk_kpis":
        agent_lapse_df,

    "monthly_agent_performance":
        monthly_agent_df,

    "telecaller_performance_summary":
        telecaller_performance_df,

    "telecaller_outcome_kpis":
        telecaller_outcome_df,

    "telecaller_performance_ranking":
        telecaller_ranking_df,

    "monthly_telecaller_performance":
        monthly_telecaller_df,

    "employee_performance_data_quality":
        employee_quality_df
}

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.93 – Publish Delta tables

# COMMAND ----------

published_tables = []
skipped_tables = []

for name, df in gold_outputs.items():

    target = f"{catalog}.gold.{name}"

    if df is None:

        skipped_tables.append(target)

        print("Skipped:", target)

        continue

    (
        df.write

        .format("delta")

        .mode("overwrite")

        .option("overwriteSchema", "true")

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
# MAGIC Step 52.94 – Verify Gold tables

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN insurance_dev.gold;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.95 – SQL agent performance report

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     agent_id,
# MAGIC     agent_name,
# MAGIC     currency,
# MAGIC     total_policies,
# MAGIC     active_policies,
# MAGIC     lapsed_policies,
# MAGIC     active_annual_premium,
# MAGIC     active_policy_ratio,
# MAGIC     performance_category
# MAGIC
# MAGIC FROM insurance_dev.gold.agent_performance_summary
# MAGIC
# MAGIC ORDER BY active_annual_premium DESC NULLS LAST;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.96 – SQL telecaller performance report

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     telecaller_id,
# MAGIC     telecaller_name,
# MAGIC     total_activities,
# MAGIC     interested_activities,
# MAGIC     follow_up_activities,
# MAGIC     known_outcome_interest_rate,
# MAGIC     outcome_coverage_pct,
# MAGIC     performance_category
# MAGIC
# MAGIC FROM insurance_dev.gold.telecaller_performance_summary
# MAGIC
# MAGIC ORDER BY known_outcome_interest_rate DESC NULLS LAST;

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 25 – Historical performance snapshots
# MAGIC
# MAGIC
# MAGIC Step 52.97 – Prepare agent snapshot

# COMMAND ----------

agent_snapshot_df = (
    agent_performance_df

    .select(
        "agent_id",
        "currency",
        "reporting_date",
        "total_policies",
        "active_policies",
        "lapsed_policies",
        "total_annual_premium",
        "active_annual_premium",
        "active_policy_ratio",
        "lapsed_policy_ratio",
        "performance_category",
        "policy_source_complete",
        "rule_version"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.98 – Prepare telecaller snapshot

# COMMAND ----------

telecaller_snapshot_df = None

if telecaller_ready:

    telecaller_snapshot_df = (
        telecaller_performance_df

        .select(
            "telecaller_id",
            "reporting_date",
            "total_activities",
            "interested_activities",
            "known_outcome_interest_rate",
            "outcome_coverage_pct",
            "performance_category",
            "rule_version"
        )

        .withColumn(
            "activity_source_complete",
            F.lit(activity_source_complete)
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.99 – Create reusable snapshot MERGE function

# COMMAND ----------

def merge_snapshot(df, target, keys):

    validate_grain(
        df,
        keys,
        target
    )

    if not spark.catalog.tableExists(target):

        (
            df.write

            .format("delta")

            .saveAsTable(target)
        )

    else:

        df.createOrReplaceTempView(
            "employee_snapshot_staging"
        )

        merge_condition = " AND ".join(
            f"t.{key} = s.{key}"
            for key in keys
        )

        spark.sql(f"""

            MERGE INTO {target} t

            USING employee_snapshot_staging s

            ON {merge_condition}

            WHEN MATCHED THEN UPDATE SET *

            WHEN NOT MATCHED THEN INSERT *

        """)

    print("Snapshot published:", target)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.100 – Publish historical snapshots

# COMMAND ----------

merge_snapshot(
    agent_snapshot_df,
    agent_snapshot,
    [
        "agent_id",
        "currency",
        "reporting_date"
    ]
)

if telecaller_snapshot_df is not None:

    merge_snapshot(
        telecaller_snapshot_df,
        telecaller_snapshot,
        [
            "telecaller_id",
            "reporting_date"
        ]
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.101 – Validate snapshot history

# COMMAND ----------

agent_history_df = spark.table(
    agent_snapshot
)

validate_grain(
    agent_history_df,
    [
        "agent_id",
        "currency",
        "reporting_date"
    ],
    "Agent Historical Snapshot"
)

reconcile(
    agent_snapshot_df,

    agent_history_df.filter(
        F.col("reporting_date")
        == F.to_date(F.lit(reporting_date))
    ),

    "Current Agent Snapshot"
)

# COMMAND ----------

if telecaller_snapshot_df is not None:

    telecaller_history_df = spark.table(
        telecaller_snapshot
    )

    validate_grain(
        telecaller_history_df,
        [
            "telecaller_id",
            "reporting_date"
        ],
        "Telecaller Historical Snapshot"
    )

    reconcile(
        telecaller_snapshot_df,

        telecaller_history_df.filter(
            F.col("reporting_date")
            == F.to_date(F.lit(reporting_date))
        ),

        "Current Telecaller Snapshot"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 26 – Historical growth using LAG()
# MAGIC
# MAGIC
# MAGIC Step 52.102 – Define historical window

# COMMAND ----------

agent_history_window = (

    Window

    .partitionBy(
        "agent_id",
        "currency"
    )

    .orderBy("reporting_date")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.103 – Retrieve previous premium

# COMMAND ----------

agent_trend_df = (
    agent_history_df

    .withColumn(
        "previous_reporting_date",

        F.lag("reporting_date")
        .over(agent_history_window)
    )

    .withColumn(
        "previous_active_premium",

        F.lag("active_annual_premium")
        .over(agent_history_window)
    )

    .withColumn(
        "previous_source_complete",

        F.lag("policy_source_complete")
        .over(agent_history_window)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.104 – Calculate portfolio growth

# COMMAND ----------

agent_trend_df = (
    agent_trend_df

    .withColumn(
        "premium_growth_pct",

        F.when(
            (F.col("previous_active_premium") > 0)

            & F.col("policy_source_complete")

            & F.col("previous_source_complete"),

            F.round(
                (
                    F.col("active_annual_premium")

                    - F.col("previous_active_premium")
                )

                / F.col("previous_active_premium")
                * 100,

                2
            )
        )
    )
)

display(agent_trend_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.105 – Telecaller performance trends

# COMMAND ----------

telecaller_trend_df = None

if telecaller_snapshot_df is not None:

    telecaller_history_window = (

        Window

        .partitionBy("telecaller_id")

        .orderBy("reporting_date")
    )

    telecaller_trend_df = (
        telecaller_history_df

        .withColumn(
            "previous_interest_rate",

            F.lag("known_outcome_interest_rate")
            .over(telecaller_history_window)
        )

        .withColumn(
            "previous_coverage_pct",

            F.lag("outcome_coverage_pct")
            .over(telecaller_history_window)
        )

        .withColumn(
            "interest_rate_change_pp",

            F.round(
                F.col("known_outcome_interest_rate")

                - F.col("previous_interest_rate"),

                2
            )
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.106 – Publish performance trends

# COMMAND ----------

trend_outputs = {
    "agent_performance_trends":
        agent_trend_df,

    "telecaller_performance_trends":
        telecaller_trend_df
}

for name, df in trend_outputs.items():

    if df is not None:

        (
            df.write

            .format("delta")

            .mode("overwrite")

            .saveAsTable(
                f"{catalog}.gold.{name}"
            )
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 27 – Incremental processing
# MAGIC
# MAGIC
# MAGIC Step 52.107 – Real-time incremental scenario

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.108 – Identify affected agents

# COMMAND ----------

affected_agents_df = spark.createDataFrame(
    [
        ("A101",)
    ],
    ["agent_id"]
)

affected_agents_df = (
    affected_agents_df.distinct()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.109 – Handle agent reassignment

# COMMAND ----------

affected_agents_df = spark.createDataFrame(
    [
        ("A101",),
        ("A102",)
    ],
    ["agent_id"]
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.110 – Prepare refreshed incremental dataset

# COMMAND ----------

incremental_agent_df = (
    agent_performance_df

    .join(
        affected_agents_df,
        "agent_id",
        "inner"
    )
)

validate_grain(
    incremental_agent_df,
    ["agent_id", "currency"],
    "Incremental Agent KPIs"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.111 – Validate incremental reporting date

# COMMAND ----------

target_agent_df = spark.table(
    agent_target
)

target_dates_df = (
    target_agent_df

    .select("reporting_date")

    .distinct()
)

if (
    target_dates_df.count() != 1

    or target_dates_df.filter(
        F.col("reporting_date")
        == F.to_date(F.lit(reporting_date))
    ).count() != 1
):

    raise RuntimeError(
        "Reporting date changed. Full refresh required."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.112 – Execute incremental Delta MERGE

# COMMAND ----------

old_affected_keys = (
    target_agent_df

    .join(
        affected_agents_df,
        "agent_id",
        "inner"
    )

    .select(
        "agent_id",
        "currency"
    )
)

removed_keys = (
    old_affected_keys

    .join(
        incremental_agent_df.select(
            "agent_id",
            "currency"
        ),

        ["agent_id", "currency"],
        "left_anti"
    )
)

if removed_keys.count() > 0:

    raise RuntimeError(
        "Removed portfolio keys detected. "
        "Use validated full refresh."
    )

incremental_agent_df.createOrReplaceTempView(
    "incremental_agent_staging"
)

spark.sql(f"""

    MERGE INTO {agent_target} t

    USING incremental_agent_staging s

    ON t.agent_id = s.agent_id

    AND t.currency = s.currency

    WHEN MATCHED THEN UPDATE SET *

    WHEN NOT MATCHED THEN INSERT *

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.113 – Incremental telecaller update

# COMMAND ----------

if telecaller_ready:

    affected_telecallers_df = (
        spark.createDataFrame(
            [("T101",)],
            ["telecaller_id"]
        )
    )

    incremental_telecaller_df = (
        telecaller_performance_df

        .join(
            affected_telecallers_df,
            "telecaller_id",
            "inner"
        )
    )

    validate_grain(
        incremental_telecaller_df,
        ["telecaller_id"],
        "Incremental Telecaller KPIs"
    )

    existing_telecaller_df = spark.table(
        telecaller_target
    )

    if existing_telecaller_df.filter(
        F.col("reporting_date").isNull()

        | (
            F.col("reporting_date")
            != F.to_date(F.lit(reporting_date))
        )
    ).count() > 0:

        raise RuntimeError(
            "Telecaller reporting date mismatch"
        )

    incremental_telecaller_df.createOrReplaceTempView(
        "incremental_telecaller_staging"
    )

    spark.sql(f"""

        MERGE INTO {telecaller_target} t

        USING incremental_telecaller_staging s

        ON t.telecaller_id = s.telecaller_id

        WHEN MATCHED THEN UPDATE SET *

        WHEN NOT MATCHED THEN INSERT *

    """)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.114 – Refresh dependent reports

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 28 – Idempotency testing
# MAGIC
# MAGIC
# MAGIC Step 52.115 – Capture current Delta version

# COMMAND ----------

previous_version = (
    spark.sql(
        f"DESCRIBE HISTORY {agent_target}"
    )

    .orderBy(F.desc("version"))

    .select("version")

    .first()[0]
)

print("Previous version:", previous_version)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.116 – Rerun the same incremental MERGE

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.117 – Compare previous and current results

# COMMAND ----------

before_df = (
    spark.read

    .option(
        "versionAsOf",
        previous_version
    )

    .table(agent_target)
)

after_df = spark.table(
    agent_target
)

reconcile(
    before_df,
    after_df,
    "Agent Performance Idempotency"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 29 – Audit logging
# MAGIC
# MAGIC
# MAGIC Step 52.118 – Create audit table

# COMMAND ----------

spark.sql(f"""

CREATE TABLE IF NOT EXISTS {audit_table} (

    run_id STRING,

    reporting_date DATE,

    source_policy_count BIGINT,

    target_policy_count BIGINT,

    agent_report_count BIGINT,

    telecaller_report_count BIGINT,

    published_table_count BIGINT,

    skipped_table_count BIGINT,

    processing_status STRING,

    execution_seconds DOUBLE,

    error_message STRING,

    execution_timestamp TIMESTAMP

)

USING DELTA

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.119 – Create reusable audit function

# COMMAND ----------

def write_employee_audit(
    status,
    source_count=None,
    target_count=None,
    agent_count=None,
    telecaller_count=None,
    published_count=None,
    skipped_count=None,
    error_message=None
):

    elapsed = (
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
                agent_count,
                telecaller_count,
                published_count,
                skipped_count,
                status,
                elapsed,
                error_message
            )
        ],

        """
        run_id STRING,
        reporting_date STRING,
        source_policy_count LONG,
        target_policy_count LONG,
        agent_report_count LONG,
        telecaller_report_count LONG,
        published_table_count LONG,
        skipped_table_count LONG,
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
# MAGIC Step 52.120 – Determine processing status

# COMMAND ----------

processing_status = (

    "PARTIAL_SUCCESS"

    if (
        not policy_source_complete

        or not activity_source_complete

        or not collection_source_complete

        or not lapse_source_complete

        or not campaign_attribution_ready

        or not telecaller_ready

        or len(skipped_tables) > 0
    )

    else "SUCCESS"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.121 – Write audit record

# COMMAND ----------

write_employee_audit(

    status=processing_status,

    source_count=source_policy_count,

    target_count=target_policy_count,

    agent_count=agent_performance_df.count(),

    telecaller_count=(
        telecaller_performance_df.count()

        if telecaller_performance_df is not None

        else None
    ),

    published_count=len(published_tables),

    skipped_count=len(skipped_tables)
)

print("Pipeline status:", processing_status)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.122 – Verify audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.employee_performance_audit
# MAGIC
# MAGIC ORDER BY execution_timestamp DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.124 – Special recovery: SCD Type 2 duplicate current records

# COMMAND ----------

duplicate_current_agents = (
    agent_df

    .filter(
        F.col("is_active") == True
    )

    .groupBy("agent_id")

    .count()

    .filter("count > 1")
)

display(duplicate_current_agents)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 52.125 – Special recovery: Missing Telecaller Fact

# COMMAND ----------

spark.sql(
    "SHOW TABLES IN insurance_dev.mart"
).show(truncate=False)

# COMMAND ----------

spark.table(
    "insurance_dev.bronze.telecaller_activity_raw"
).printSchema()