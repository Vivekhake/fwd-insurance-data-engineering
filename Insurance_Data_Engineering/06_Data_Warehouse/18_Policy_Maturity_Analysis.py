# Databricks notebook source
# MAGIC %md
# MAGIC Step 50.5 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.6 – Centralized configuration

# COMMAND ----------

catalog = "insurance_dev"

policy_fact = f"{catalog}.mart.fact_policy"

dim_date = f"{catalog}.mart.dim_date"
dim_customer = f"{catalog}.mart.dim_customer"
dim_agent = f"{catalog}.mart.dim_agent"
dim_product = f"{catalog}.mart.dim_product"

maturity_table = (
    f"{catalog}.gold.policy_maturity_analysis"
)

snapshot_table = (
    f"{catalog}.mart.fact_policy_maturity_snapshot"
)

audit_table = (
    f"{catalog}.operations.policy_maturity_audit"
)

reporting_date = datetime.now(
    ZoneInfo("Asia/Singapore")
).date().isoformat()

run_id = str(uuid.uuid4())

start_time = datetime.now(timezone.utc)

rule_version = "PRACTICE_V1"

print("Reporting date:", reporting_date)
print("Run ID:", run_id)

# COMMAND ----------

# MAGIC %md
# MAGIC For reproducing our sample output, you can temporarily use:

# COMMAND ----------

reporting_date = "2026-12-20"

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 3 – Source dependency validation
# MAGIC
# MAGIC
# MAGIC Step 50.7 – Validate source tables

# COMMAND ----------

required_tables = [
    policy_fact,
    dim_date,
    dim_customer,
    dim_agent,
    dim_product
]

missing_tables = [
    table
    for table in required_tables
    if not spark.catalog.tableExists(table)
]

if missing_tables:
    raise RuntimeError(
        f"Missing source tables: {missing_tables}"
    )

print("Source dependency validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.8 – Read source datasets

# COMMAND ----------

policy_df = spark.table(policy_fact)

date_df = spark.table(dim_date)

customer_df = spark.table(dim_customer)

agent_df = spark.table(dim_agent)

product_df = spark.table(dim_product)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.9 – Source profiling

# COMMAND ----------

source_datasets = {
    "Policy Fact": policy_df,
    "Date Dimension": date_df,
    "Customer Dimension": customer_df,
    "Agent Dimension": agent_df,
    "Product Dimension": product_df
}

for name, df in source_datasets.items():

    print("\nDataset:", name)

    print("Record count:", df.count())

    df.printSchema()

# COMMAND ----------

display(policy_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.10 – Create mandatory column validation function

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
# MAGIC Step 50.11 – Validate mandatory columns

# COMMAND ----------

validate_columns(
    policy_df,
    [
        "policy_id",
        "customer_sk",
        "agent_sk",
        "product_sk",
        "start_date_sk",
        "maturity_date_sk",
        "annual_premium",
        "monthly_premium",
        "currency",
        "business_policy_status"
    ],
    "Policy Fact"
)

validate_columns(
    date_df,
    ["date_sk", "full_date"],
    "Date Dimension"
)

validate_columns(
    customer_df,
    ["customer_sk", "customer_id",
     "customer_name", "region"],
    "Customer Dimension"
)

validate_columns(
    agent_df,
    ["agent_sk", "agent_id", "agent_name"],
    "Agent Dimension"
)

validate_columns(
    product_df,
    ["product_sk", "product_id", "product_name"],
    "Product Dimension"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Expected output:
# MAGIC
# MAGIC Policy Fact: Column validation successful
# MAGIC
# MAGIC Date Dimension: Column validation successful
# MAGIC
# MAGIC Customer Dimension: Column validation successful
# MAGIC
# MAGIC Agent Dimension: Column validation successful
# MAGIC
# MAGIC Product Dimension: Column validation successful

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 4 – Grain and financial validation
# MAGIC
# MAGIC
# MAGIC Step 50.12 – Create reusable grain validation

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

    invalid_count = (
        df.filter(invalid_condition).count()
    )

    duplicates = (
        df.groupBy(*keys)
        .count()
        .filter("count > 1")
    )

    duplicate_count = duplicates.count()

    if invalid_count > 0 or duplicate_count > 0:

        display(duplicates)

        raise RuntimeError(
            f"{name}: Grain validation failed. "
            f"Invalid keys: {invalid_count}, "
            f"Duplicate groups: {duplicate_count}"
        )

    print(f"{name}: Grain validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.13 – Standardize Policy Fact

# COMMAND ----------

policy_cleaned_df = (
    policy_df

    .withColumn(
        "policy_id",
        F.trim(F.col("policy_id").cast("string"))
    )

    .withColumn(
        "business_policy_status",
        F.upper(F.trim("business_policy_status"))
    )

    .withColumn(
        "currency",
        F.upper(F.trim("currency"))
    )

    .withColumn(
        "annual_premium",
        F.expr(
            "try_cast(annual_premium AS DECIMAL(20,2))"
        )
    )

    .withColumn(
        "monthly_premium",
        F.expr(
            "try_cast(monthly_premium AS DECIMAL(20,2))"
        )
    )
)

validate_grain(
    policy_cleaned_df,
    ["policy_id"],
    "Policy Fact"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.14 – Validate financial values

# COMMAND ----------

invalid_financial_df = (
    policy_cleaned_df

    .filter(
        F.col("annual_premium").isNull()

        | (F.col("annual_premium") < 0)

        | F.col("monthly_premium").isNull()

        | (F.col("monthly_premium") < 0)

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
# MAGIC Phase 5 – Role-playing Date Dimension
# MAGIC
# MAGIC
# MAGIC Step 50.15 – Understand the concept

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.16 – Prepare Date Dimension lookup

# COMMAND ----------

date_lookup_df = (
    date_df

    .select(
        "date_sk",
        F.expr(
            "try_cast(full_date AS DATE)"
        ).alias("full_date")
    )
)

validate_grain(
    date_lookup_df,
    ["date_sk"],
    "Date Dimension Key"
)

validate_grain(
    date_lookup_df,
    ["full_date"],
    "Date Dimension Date"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.17 – Prepare start date lookup

# COMMAND ----------

start_date_lookup = (
    date_lookup_df

    .select(
        F.col("date_sk").alias("start_date_sk"),

        F.col("full_date")
        .alias("policy_start_date")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.18 – Prepare maturity date lookup

# COMMAND ----------

maturity_date_lookup = (
    date_lookup_df

    .select(
        F.col("date_sk").alias("maturity_date_sk"),

        F.col("full_date")
        .alias("policy_maturity_date")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.19 – Join Policy Fact with Date Dimension

# COMMAND ----------

policy_date_df = (
    policy_cleaned_df

    .drop(
        "policy_start_date",
        "policy_maturity_date"
    )

    .join(
        start_date_lookup,
        "start_date_sk",
        "left"
    )

    .join(
        maturity_date_lookup,
        "maturity_date_sk",
        "left"
    )
)

display(
    policy_date_df.select(
        "policy_id",
        "policy_start_date",
        "policy_maturity_date"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.20 – Validate join record count

# COMMAND ----------

before_count = policy_cleaned_df.count()

after_count = policy_date_df.count()

if before_count != after_count:

    raise RuntimeError(
        "Policy count changed after date joins"
    )

print("Before join:", before_count)
print("After join:", after_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 6 – Date quality validation
# MAGIC
# MAGIC
# MAGIC Step 50.21 – Identify missing and invalid dates

# COMMAND ----------

policy_date_df = (
    policy_date_df

    .withColumn(
        "date_quality_status",

        F.when(
            F.col("start_date_sk").isNotNull()
            & F.col("policy_start_date").isNull(),
            "START_DATE_LOOKUP_FAILED"
        )

        .when(
            F.col("maturity_date_sk").isNotNull()
            & F.col("policy_maturity_date").isNull(),
            "MATURITY_DATE_LOOKUP_FAILED"
        )

        .when(
            F.col("policy_start_date").isNull(),
            "START_DATE_MISSING"
        )

        .when(
            F.col("policy_maturity_date").isNull(),
            "MATURITY_DATE_MISSING"
        )

        .when(
            F.col("policy_maturity_date")
            < F.col("policy_start_date"),
            "INVALID_DATE_RANGE"
        )

        .otherwise("VALID")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.22 – Generate date quality report

# COMMAND ----------

display(
    policy_date_df

    .groupBy("date_quality_status")

    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.23 – Identify records requiring review

# COMMAND ----------

date_review_df = (
    policy_date_df

    .filter(
        F.col("date_quality_status") != "VALID"
    )

    .select(
        "policy_id",
        "start_date_sk",
        "maturity_date_sk",
        "policy_start_date",
        "policy_maturity_date",
        "date_quality_status"
    )
)

display(date_review_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 7 – Business transformations
# MAGIC
# MAGIC
# MAGIC Step 50.24 – Add dynamic reporting date

# COMMAND ----------

policy_maturity_df = (
    policy_date_df

    .withColumn(
        "reporting_date",
        F.to_date(F.lit(reporting_date))
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.25 – Calculate remaining maturity days

# COMMAND ----------

policy_maturity_df = (
    policy_maturity_df

    .withColumn(
        "remaining_maturity_days",

        F.when(
            F.col("date_quality_status") == "VALID",

            F.datediff(
                F.col("policy_maturity_date"),
                F.col("reporting_date")
            )
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.26 – Calculate policy duration

# COMMAND ----------

policy_maturity_df = (
    policy_maturity_df

    .withColumn(
        "policy_duration_days",

        F.when(
            F.col("date_quality_status") == "VALID",

            F.datediff(
                "policy_maturity_date",
                "policy_start_date"
            )
        )
    )

    .withColumn(
        "policy_duration_years",

        F.when(
            F.col("date_quality_status") == "VALID",

            F.round(
                F.months_between(
                    "policy_maturity_date",
                    "policy_start_date"
                ) / 12,
                2
            )
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.27 – Calculate policy age

# COMMAND ----------

policy_maturity_df = (
    policy_maturity_df

    .withColumn(
        "policy_age_days",

        F.datediff(
            "reporting_date",
            "policy_start_date"
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.28 – Generate maturity calendar columns

# COMMAND ----------

policy_maturity_df = (
    policy_maturity_df

    .withColumn(
        "maturity_month",
        F.trunc("policy_maturity_date", "month")
    )

    .withColumn(
        "maturity_quarter",

        F.to_date(
            F.date_trunc(
                "quarter",
                "policy_maturity_date"
            )
        )
    )

    .withColumn(
        "maturity_year",
        F.year("policy_maturity_date")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 8 – Maturity classification
# MAGIC
# MAGIC
# MAGIC Step 50.29 – Define business rules

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.30 – Implement maturity classification

# COMMAND ----------

policy_maturity_df = (
    policy_maturity_df

    .withColumn(
        "maturity_category",

        F.when(
            F.col("business_policy_status") == "MATURED",
            "ALREADY_MATURED"
        )

        .when(
            F.col("business_policy_status")
            .isin("LAPSED", "CANCELLED", "EXPIRED"),
            "NOT_ELIGIBLE"
        )

        .when(
            F.col("business_policy_status").isNull()
            | (
                F.col("business_policy_status")
                != "ACTIVE"
            ),
            "UNKNOWN_MATURITY"
        )

        .when(
            F.col("date_quality_status") != "VALID",
            "UNKNOWN_MATURITY"
        )

        .when(
            F.col("policy_age_days") < 0,
            "UNKNOWN_MATURITY"
        )

        .when(
            F.col("remaining_maturity_days") < 0,
            "MATURITY_DATE_PASSED"
        )

        .when(
            F.col("remaining_maturity_days") == 0,
            "MATURITY_TODAY"
        )

        .when(
            F.col("remaining_maturity_days") <= 30,
            "WITHIN_30_DAYS"
        )

        .when(
            F.col("remaining_maturity_days") <= 60,
            "WITHIN_60_DAYS"
        )

        .when(
            F.col("remaining_maturity_days") <= 90,
            "WITHIN_90_DAYS"
        )

        .otherwise("ABOVE_90_DAYS")
    )

    .withColumn(
        "maturity_rule_version",
        F.lit(rule_version)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.31 – Understand condition execution

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.32 – Generate status mismatch indicator

# COMMAND ----------

policy_maturity_df = (
    policy_maturity_df

    .withColumn(
        "maturity_status_mismatch",

        F.when(
            (
                F.col("business_policy_status")
                == "ACTIVE"
            )

            & (
                F.col("remaining_maturity_days") < 0
            ),

            1
        ).otherwise(0)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.33 – Display maturity results

# COMMAND ----------

display(
    policy_maturity_df.select(
        "policy_id",
        "business_policy_status",
        "policy_maturity_date",
        "reporting_date",
        "remaining_maturity_days",
        "maturity_category",
        "maturity_status_mismatch"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 9 – Maturity KPI indicators
# MAGIC
# MAGIC
# MAGIC Step 50.34 – Create active and eligible policy flags

# COMMAND ----------

upcoming_categories = [
    "WITHIN_30_DAYS",
    "WITHIN_60_DAYS",
    "WITHIN_90_DAYS",
    "ABOVE_90_DAYS"
]

policy_maturity_df = (
    policy_maturity_df

    .withColumn(
        "is_active_policy",

        F.when(
            F.col("business_policy_status") == "ACTIVE",
            1
        ).otherwise(0)
    )

    .withColumn(
        "is_upcoming_maturity",

        F.when(
            F.col("maturity_category")
            .isin(*upcoming_categories),
            1
        ).otherwise(0)
    )

    .withColumn(
        "is_maturity_today",

        F.when(
            F.col("maturity_category")
            == "MATURITY_TODAY",
            1
        ).otherwise(0)
    )
)

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.35 – Generate cumulative maturity indicators

# COMMAND ----------

for days in [30, 60, 90]:

    policy_maturity_df = (
        policy_maturity_df

        .withColumn(
            f"is_maturity_within_{days}",

            F.when(
                (F.col("is_upcoming_maturity") == 1)

                & F.col("remaining_maturity_days")
                   .between(1, days),

                1
            ).otherwise(0)
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.36 – Calculate annual premium exposure

# COMMAND ----------

policy_maturity_df = (
    policy_maturity_df

    .withColumn(
        "annual_premium_exposure_90_days",

        F.when(
            F.col("is_maturity_within_90") == 1,
            F.col("annual_premium")
        )

        .when(
            F.col("maturity_category")
            == "UNKNOWN_MATURITY",
            F.lit(None).cast("decimal(20,2)")
        )

        .otherwise(
            F.lit(0).cast("decimal(20,2)")
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.37 – Handle unavailable maturity payout

# COMMAND ----------

policy_maturity_df = (
    policy_maturity_df

    .withColumn(
        "maturity_payout_amount",
        F.lit(None).cast("decimal(20,2)")
    )

    .withColumn(
        "maturity_payout_available",
        F.lit(False)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 10 – Dimension enrichment
# MAGIC
# MAGIC
# MAGIC Step 50.38 – Prepare Customer Dimension

# COMMAND ----------

customer_lookup = (
    customer_df.select(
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
    "Customer Dimension"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.39 – Prepare Agent Dimension

# COMMAND ----------

agent_lookup = (
    agent_df.select(
        "agent_sk",
        "agent_id",
        "agent_name"
    )
)

validate_grain(
    agent_lookup,
    ["agent_sk"],
    "Agent Dimension"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.40 – Prepare Product Dimension

# COMMAND ----------

product_lookup = (
    product_df.select(
        "product_sk",
        "product_id",
        "product_name"
    )
)

validate_grain(
    product_lookup,
    ["product_sk"],
    "Product Dimension"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.41 – Perform dimension enrichment

# COMMAND ----------

maturity_enriched_df = (
    policy_maturity_df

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

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.42 – Validate dimension references

# COMMAND ----------

invalid_dimension_df = (
    maturity_enriched_df

    .filter(
        F.col("customer_id").isNull()
        | F.col("agent_id").isNull()
        | F.col("product_id").isNull()
    )
)

if invalid_dimension_df.count() > 0:

    display(invalid_dimension_df)

    raise RuntimeError(
        "Missing maturity dimension references"
    )

validate_grain(
    maturity_enriched_df,
    ["policy_id"],
    "Enriched Policy Maturity"
)

assert (
    maturity_enriched_df.count()
    == policy_cleaned_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 11 – Business KPI generation
# MAGIC
# MAGIC
# MAGIC Step 50.43 – Create reusable maturity KPI function

# COMMAND ----------

def calculate_maturity_kpis(df, keys):

    return (
        df.groupBy(*keys)

        .agg(
            F.count("*")
            .alias("total_policies"),

            F.sum("is_active_policy")
            .alias("active_policies"),

            F.sum("is_maturity_today")
            .alias("maturity_today"),

            F.sum("is_maturity_within_30")
            .alias("upcoming_30_days"),

            F.sum("is_maturity_within_60")
            .alias("upcoming_60_days"),

            F.sum("is_maturity_within_90")
            .alias("upcoming_90_days"),

            F.sum(
                F.when(
                    F.col("maturity_category")
                    == "ALREADY_MATURED",
                    1
                ).otherwise(0)
            ).alias("already_matured"),

            F.sum(
                F.when(
                    F.col("maturity_category")
                    == "UNKNOWN_MATURITY",
                    1
                ).otherwise(0)
            ).alias("unknown_maturity"),

            F.sum(
                F.when(
                    F.col("maturity_category")
                    == "ABOVE_90_DAYS",
                    1
                ).otherwise(0)
            ).alias("above_90_days"),

            F.sum("maturity_status_mismatch")
            .alias("status_mismatch_count"),

            F.sum("annual_premium")
            .alias("total_annual_premium"),

            F.sum(
                F.when(
                    F.col("is_maturity_within_90") == 1,
                    F.col("annual_premium")
                ).otherwise(0)
            ).alias("known_90_day_premium_exposure"),

            F.sum(
                F.when(
                    (F.col("is_active_policy") == 1)
                    & (
                        F.col("maturity_category")
                        == "UNKNOWN_MATURITY"
                    ),
                    1
                ).otherwise(0)
            ).alias("unassessed_active_policies")
        )

        .withColumn(
            "maturity_assessment_coverage_pct",

            F.when(
                F.col("active_policies") > 0,

                F.round(
                    (
                        F.col("active_policies")
                        - F.col("unassessed_active_policies")
                    )
                    / F.col("active_policies") * 100,
                    2
                )
            )
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.44 – Overall maturity summary

# COMMAND ----------

maturity_summary_df = calculate_maturity_kpis(
    maturity_enriched_df,
    ["currency", "reporting_date"]
)

display(maturity_summary_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.45 – Customer-wise maturity KPIs

# COMMAND ----------

customer_maturity_df = calculate_maturity_kpis(
    maturity_enriched_df,
    [
        "customer_id",
        "currency",
        "reporting_date"
    ]
)

display(customer_maturity_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.46 – Region-wise maturity KPIs

# COMMAND ----------

region_maturity_df = calculate_maturity_kpis(
    maturity_enriched_df,
    [
        "customer_region",
        "currency",
        "reporting_date"
    ]
)

display(region_maturity_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.47 – Agent-wise maturity KPIs

# COMMAND ----------

agent_maturity_df = calculate_maturity_kpis(
    maturity_enriched_df,
    [
        "agent_id",
        "currency",
        "reporting_date"
    ]
)

display(agent_maturity_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.48 – Product-wise maturity KPIs

# COMMAND ----------

product_maturity_df = calculate_maturity_kpis(
    maturity_enriched_df,
    [
        "product_id",
        "currency",
        "reporting_date"
    ]
)

display(product_maturity_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 12 – Monthly, quarterly and yearly forecast
# MAGIC
# MAGIC
# MAGIC Step 50.49 – Prepare eligible maturity forecast records

# COMMAND ----------

forecast_base_df = (
    maturity_enriched_df

    .filter(
        F.col("is_upcoming_maturity") == 1
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.50 – Create reusable forecast function

# COMMAND ----------

def generate_maturity_forecast(df, period_column):

    return (
        df.groupBy(
            period_column,
            "currency",
            "reporting_date"
        )

        .agg(
            F.count("*")
            .alias("total_maturing_policies"),

            F.countDistinct("customer_id")
            .alias("total_customers"),

            F.sum("annual_premium")
            .alias("annual_premium_exposure")
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.51 – Monthly maturity forecast

# COMMAND ----------

monthly_maturity_df = (
    generate_maturity_forecast(
        forecast_base_df,
        "maturity_month"
    )
)

display(
    monthly_maturity_df
    .orderBy("maturity_month")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.52 – Quarterly maturity forecast

# COMMAND ----------

quarterly_maturity_df = (
    generate_maturity_forecast(
        forecast_base_df,
        "maturity_quarter"
    )
)

display(
    quarterly_maturity_df
    .orderBy("maturity_quarter")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.53 – Yearly maturity forecast

# COMMAND ----------

yearly_maturity_df = (
    generate_maturity_forecast(
        forecast_base_df,
        "maturity_year"
    )
)

display(
    yearly_maturity_df
    .orderBy("maturity_year")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 13 – Customer follow-up priority
# MAGIC
# MAGIC
# MAGIC Step 50.54 – Create maturity priority

# COMMAND ----------

maturity_enriched_df = (
    maturity_enriched_df

    .withColumn(
        "followup_priority",

        F.when(
            F.col("maturity_category")
            == "MATURITY_TODAY", 1
        )

        .when(
            F.col("maturity_category")
            == "WITHIN_30_DAYS", 2
        )

        .when(
            F.col("maturity_category")
            == "WITHIN_60_DAYS", 3
        )

        .when(
            F.col("maturity_category")
            == "WITHIN_90_DAYS", 4
        )

        .when(
            F.col("maturity_category")
            == "ABOVE_90_DAYS", 5
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.55 – Generate recommended action

# COMMAND ----------

maturity_enriched_df = (
    maturity_enriched_df

    .withColumn(
        "recommended_action",

        F.when(
            F.col("maturity_category")
            == "MATURITY_TODAY",
            "IMMEDIATE_MATURITY_REVIEW"
        )

        .when(
            F.col("maturity_category")
            == "WITHIN_30_DAYS",
            "PRIORITY_CUSTOMER_FOLLOWUP"
        )

        .when(
            F.col("maturity_category")
            == "WITHIN_60_DAYS",
            "PREPARE_MATURITY_SERVICES"
        )

        .when(
            F.col("maturity_category")
            == "WITHIN_90_DAYS",
            "PLAN_CUSTOMER_ENGAGEMENT"
        )

        .when(
            F.col("maturity_category")
            == "MATURITY_DATE_PASSED",
            "INVESTIGATE_POLICY_STATUS"
        )

        .when(
            F.col("maturity_category")
            == "UNKNOWN_MATURITY",
            "VERIFY_POLICY_INFORMATION"
        )

        .when(
            F.col("maturity_category")
            == "ABOVE_90_DAYS",
            "ROUTINE_MONITORING"
        )

        .otherwise("NO_ACTIVE_FOLLOWUP")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.56 – Implement Window Function

# COMMAND ----------

priority_window = (

    Window

    .partitionBy("currency")

    .orderBy(
        F.col("followup_priority").asc(),

        F.col("remaining_maturity_days").asc(),

        F.col("annual_premium").desc(),

        F.col("policy_id").asc()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.57 – Generate follow-up ranking

# COMMAND ----------

maturity_followup_df = (
    maturity_enriched_df

    .filter(
        F.col("followup_priority").between(1, 4)
    )

    .withColumn(
        "followup_rank",

        F.row_number().over(priority_window)
    )

    .select(
        "followup_rank",
        "policy_id",
        "customer_id",
        "agent_id",
        "currency",
        "policy_maturity_date",
        "remaining_maturity_days",
        "annual_premium",
        "maturity_category",
        "recommended_action",
        "reporting_date"
    )
)

display(
    maturity_followup_df
    .orderBy("currency", "followup_rank")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 14 – Financial reconciliation
# MAGIC
# MAGIC
# MAGIC Step 50.58 – Create reusable reconciliation function

# COMMAND ----------

def reconcile(source, target, name):

    target = target.select(*source.columns)

    source_difference = (
        source.exceptAll(target).count()
    )

    target_difference = (
        target.exceptAll(source).count()
    )

    if source_difference > 0 or target_difference > 0:

        raise RuntimeError(
            f"Reconciliation failed: {name}"
        )

    print(f"Reconciliation successful: {name}")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.59 – Validate policy financial information

# COMMAND ----------

reconcile(
    policy_cleaned_df.select(
        "policy_id",
        "currency",
        "annual_premium",
        "monthly_premium"
    ),

    maturity_enriched_df.select(
        "policy_id",
        "currency",
        "annual_premium",
        "monthly_premium"
    ),

    "Policy Maturity Financial Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.60 – Reconcile forecast amounts

# COMMAND ----------

forecast_source_totals = (
    forecast_base_df

    .groupBy("currency")

    .agg(
        F.count("*").alias("policy_count"),

        F.sum("annual_premium")
        .alias("premium_amount")
    )
)

# COMMAND ----------

for name, forecast_df in [
    ("Monthly", monthly_maturity_df),
    ("Quarterly", quarterly_maturity_df),
    ("Yearly", yearly_maturity_df)
]:

    forecast_totals = (
        forecast_df

        .groupBy("currency")

        .agg(
            F.sum("total_maturing_policies")
            .alias("policy_count"),

            F.sum("annual_premium_exposure")
            .alias("premium_amount")
        )
    )

    reconcile(
        forecast_source_totals,
        forecast_totals,
        f"{name} Forecast"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.61 – Validate maturity bucket boundaries

# COMMAND ----------

invalid_maturity_df = (
    maturity_enriched_df

    .filter(

        (
            (F.col("maturity_category") == "WITHIN_30_DAYS")
            & (~F.col("remaining_maturity_days").between(1, 30))
        )

        | (
            (F.col("maturity_category") == "WITHIN_60_DAYS")
            & (~F.col("remaining_maturity_days").between(31, 60))
        )

        | (
            (F.col("maturity_category") == "WITHIN_90_DAYS")
            & (~F.col("remaining_maturity_days").between(61, 90))
        )

        | (
            (F.col("is_upcoming_maturity") == 1)
            & (
                (F.col("is_active_policy") != 1)
                | F.col("remaining_maturity_days").isNull()
            )
        )
    )
)

if invalid_maturity_df.count() > 0:

    display(invalid_maturity_df)

    raise RuntimeError(
        "Invalid maturity classification"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.62 – Final grain validation

# COMMAND ----------

validate_grain(
    maturity_enriched_df,
    ["policy_id"],
    "Final Policy Maturity"
)

validate_grain(
    maturity_followup_df,
    ["policy_id"],
    "Maturity Followup"
)

print("Final validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 15 – Gold Layer publication
# MAGIC
# MAGIC
# MAGIC Step 50.63 – Configure target datasets

# COMMAND ----------

gold_outputs = {

    "policy_maturity_analysis":
        maturity_enriched_df,

    "policy_maturity_summary":
        maturity_summary_df,

    "customer_maturity_kpis":
        customer_maturity_df,

    "region_maturity_kpis":
        region_maturity_df,

    "agent_maturity_kpis":
        agent_maturity_df,

    "product_maturity_kpis":
        product_maturity_df,

    "monthly_maturity_forecast":
        monthly_maturity_df,

    "quarterly_maturity_kpis":
        quarterly_maturity_df,

    "yearly_maturity_kpis":
        yearly_maturity_df,

    "maturity_followup_priority":
        maturity_followup_df,

    "maturity_date_review":
        date_review_df.withColumn(
            "reporting_date",
            F.to_date(F.lit(reporting_date))
        )
}

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.64 – Write Gold Delta tables

# COMMAND ----------

if maturity_enriched_df.count() == 0:

    raise RuntimeError(
        "Empty Policy Maturity dataset"
    )

published_tables = []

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

    published_tables.append(target)

    print("Published:", target)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.65 – Verify Gold tables using SQL

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN insurance_dev.gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     maturity_category,
# MAGIC     currency,
# MAGIC     COUNT(*) AS total_policies,
# MAGIC     SUM(annual_premium) AS annual_premium
# MAGIC
# MAGIC FROM insurance_dev.gold.policy_maturity_analysis
# MAGIC
# MAGIC GROUP BY
# MAGIC     maturity_category,
# MAGIC     currency;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.66 – SQL business query

# COMMAND ----------

# MAGIC %md
# MAGIC Question: Find active policies maturing within the next 30 days.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     policy_id,
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     policy_maturity_date,
# MAGIC     remaining_maturity_days,
# MAGIC     annual_premium,
# MAGIC     currency
# MAGIC
# MAGIC FROM insurance_dev.gold.policy_maturity_analysis
# MAGIC
# MAGIC WHERE is_maturity_within_30 = 1
# MAGIC
# MAGIC ORDER BY remaining_maturity_days ASC;

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 16 – Historical maturity snapshot
# MAGIC
# MAGIC
# MAGIC Step 50.67 – Understand historical reporting

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.68 – Prepare snapshot dataset

# COMMAND ----------

snapshot_df = (
    maturity_enriched_df

    .select(
        "policy_id",
        "customer_id",
        "agent_id",
        "currency",
        "reporting_date",
        "business_policy_status",
        "policy_maturity_date",
        "remaining_maturity_days",
        "maturity_category",
        "maturity_rule_version",
        "annual_premium",
        "maturity_status_mismatch"
    )
)

validate_grain(
    snapshot_df,
    ["policy_id", "reporting_date"],
    "Maturity Snapshot"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.69 – Implement Delta MERGE

# COMMAND ----------

if not spark.catalog.tableExists(snapshot_table):

    (
        snapshot_df.write

        .format("delta")

        .saveAsTable(snapshot_table)
    )

else:

    snapshot_df.createOrReplaceTempView(
        "maturity_snapshot_staging"
    )

    spark.sql(f"""

        MERGE INTO {snapshot_table} t

        USING maturity_snapshot_staging s

        ON t.policy_id = s.policy_id

        AND t.reporting_date = s.reporting_date

        WHEN MATCHED THEN UPDATE SET *

        WHEN NOT MATCHED THEN INSERT *

    """)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.70 – Validate snapshot history

# COMMAND ----------

snapshot_history_df = spark.table(snapshot_table)

validate_grain(
    snapshot_history_df,
    ["policy_id", "reporting_date"],
    "Historical Maturity Snapshot"
)

reconcile(
    snapshot_df,

    snapshot_history_df.filter(
        F.col("reporting_date")
        == F.to_date(F.lit(reporting_date))
    ),

    "Current Maturity Snapshot"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 17 – Maturity category transition
# MAGIC
# MAGIC
# MAGIC Step 50.71 – Define historical Window Function

# COMMAND ----------

history_window = (

    Window

    .partitionBy("policy_id")

    .orderBy("reporting_date")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.72 – Retrieve previous maturity category

# COMMAND ----------

maturity_transition_df = (
    snapshot_history_df

    .withColumn(
        "previous_maturity_category",

        F.lag("maturity_category")
        .over(history_window)
    )

    .withColumn(
        "previous_maturity_date",

        F.lag("policy_maturity_date")
        .over(history_window)
    )

    .withColumn(
        "previous_reporting_date",

        F.lag("reporting_date")
        .over(history_window)
    )

    .withColumn(
        "previous_rule_version",

        F.lag("maturity_rule_version")
        .over(history_window)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.73 – Calculate transition status

# COMMAND ----------

maturity_transition_df = (
    maturity_transition_df

    .withColumn(
        "maturity_transition",

        F.when(
            F.col("previous_reporting_date").isNull(),
            "FIRST_OBSERVATION"
        )

        .when(
            F.col("previous_rule_version")
            != F.col("maturity_rule_version"),
            "RULE_VERSION_CHANGED"
        )

        .when(
            ~F.col("previous_maturity_date").eqNullSafe(
                F.col("policy_maturity_date")
            ),
            "MATURITY_DATE_CHANGED"
        )

        .when(
            F.col("previous_maturity_category")
            == F.col("maturity_category"),
            "UNCHANGED"
        )

        .when(
            F.col("maturity_category")
            == "ALREADY_MATURED",
            "STATUS_CHANGED_TO_MATURED"
        )

        .when(
            F.col("maturity_category")
            == "MATURITY_TODAY",
            "MATURITY_DATE_REACHED"
        )

        .when(
            F.col("maturity_category")
            == "MATURITY_DATE_PASSED",
            "MATURITY_DATE_PASSED"
        )

        .otherwise("CATEGORY_CHANGED")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.74 – Generate transition KPIs

# COMMAND ----------

transition_kpi_df = (
    maturity_transition_df

    .groupBy(
        "reporting_date",
        "currency",
        "maturity_transition"
    )

    .count()

    .withColumnRenamed(
        "count",
        "policy_count"
    )
)

display(transition_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.75 – Publish transition report

# COMMAND ----------

(
    transition_kpi_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(
        f"{catalog}.gold.maturity_transition_kpis"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 18 – Incremental processing
# MAGIC
# MAGIC
# MAGIC Step 50.76 – Real-time incremental scenario

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.77 – Identify affected policies

# COMMAND ----------

affected_policy_df = spark.createDataFrame(
    [("P101",)],
    ["policy_id"]
).distinct()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.78 – Prepare incremental records

# COMMAND ----------

incremental_maturity_df = (
    maturity_enriched_df

    .join(
        affected_policy_df,
        "policy_id",
        "inner"
    )
)

validate_grain(
    incremental_maturity_df,
    ["policy_id"],
    "Incremental Maturity"
)

display(incremental_maturity_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.79 – Validate same-day incremental processing

# COMMAND ----------

target_dates = (
    spark.table(maturity_table)

    .select("reporting_date")

    .distinct()
)

if (
    target_dates.count() != 1

    or target_dates.filter(
        F.col("reporting_date")
        == F.to_date(F.lit(reporting_date))
    ).count() != 1
):

    raise RuntimeError(
        "Reporting date changed. "
        "Full daily refresh required."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.80 – Execute incremental MERGE

# COMMAND ----------

incremental_maturity_df.createOrReplaceTempView(
    "incremental_maturity_staging"
)

spark.sql(f"""

    MERGE INTO {maturity_table} t

    USING incremental_maturity_staging s

    ON t.policy_id = s.policy_id

    WHEN MATCHED THEN UPDATE SET *

    WHEN NOT MATCHED THEN INSERT *

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.81 – Daily processing strategy

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 19 – Idempotency testing
# MAGIC
# MAGIC
# MAGIC Step 50.82 – Capture current Delta version

# COMMAND ----------

previous_version = (
    spark.sql(
        f"DESCRIBE HISTORY {maturity_table}"
    )

    .orderBy(F.desc("version"))

    .select("version")

    .first()[0]
)

print("Previous version:", previous_version)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.83 – Rerun incremental MERGE
# MAGIC
# MAGIC
# MAGIC Execute Step 50.80 again with exactly the same input records.

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.84 – Compare previous and current versions

# COMMAND ----------

before_df = (
    spark.read

    .option(
        "versionAsOf",
        previous_version
    )

    .table(maturity_table)
)

after_df = spark.table(maturity_table)

reconcile(
    before_df,
    after_df,
    "Maturity Idempotency"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 20 – Audit logging
# MAGIC
# MAGIC
# MAGIC Step 50.85 – Create audit table

# COMMAND ----------

spark.sql(f"""

CREATE TABLE IF NOT EXISTS {audit_table} (

    run_id STRING,

    reporting_date DATE,

    total_policies BIGINT,

    active_policies BIGINT,

    upcoming_30_days BIGINT,

    upcoming_60_days BIGINT,

    upcoming_90_days BIGINT,

    unknown_maturity BIGINT,

    status_mismatch_count BIGINT,

    processing_status STRING,

    execution_seconds DOUBLE,

    error_message STRING,

    execution_timestamp TIMESTAMP

)

USING DELTA

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.86 – Calculate audit metrics

# COMMAND ----------

audit_metrics = (
    maturity_enriched_df

    .agg(
        F.count("*").alias("total"),

        F.sum("is_active_policy").alias("active"),

        F.sum("is_maturity_within_30").alias("days30"),

        F.sum("is_maturity_within_60").alias("days60"),

        F.sum("is_maturity_within_90").alias("days90"),

        F.sum(
            F.when(
                F.col("maturity_category")
                == "UNKNOWN_MATURITY",
                1
            ).otherwise(0)
        ).alias("unknown"),

        F.sum("maturity_status_mismatch")
        .alias("mismatch")
    )

    .first()
)

execution_seconds = (
    datetime.now(timezone.utc) - start_time
).total_seconds()

processing_status = (

    "SUCCESS"

    if audit_metrics["unknown"] == 0
    and audit_metrics["mismatch"] == 0

    else "PARTIAL_SUCCESS"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.87 – Prepare audit schema

# COMMAND ----------

audit_schema = """
    run_id STRING,
    reporting_date STRING,
    total_policies LONG,
    active_policies LONG,
    upcoming_30_days LONG,
    upcoming_60_days LONG,
    upcoming_90_days LONG,
    unknown_maturity LONG,
    status_mismatch_count LONG,
    processing_status STRING,
    execution_seconds DOUBLE,
    error_message STRING
"""

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.88 – Generate audit record

# COMMAND ----------

audit_df = spark.createDataFrame(
    [
        (
            run_id,
            reporting_date,
            audit_metrics["total"],
            audit_metrics["active"],
            audit_metrics["days30"],
            audit_metrics["days60"],
            audit_metrics["days90"],
            audit_metrics["unknown"],
            audit_metrics["mismatch"],
            processing_status,
            execution_seconds,
            None
        )
    ],
    audit_schema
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
# MAGIC Step 50.89 – Write audit table

# COMMAND ----------

(
    audit_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(audit_table)
)

display(audit_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.90 – Failure audit function

# COMMAND ----------

def log_pipeline_failure(error):

    elapsed = (
        datetime.now(timezone.utc) - start_time
    ).total_seconds()

    failure_df = spark.createDataFrame(
        [
            (
                run_id,
                reporting_date,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                "FAILED",
                elapsed,
                str(error)[:4000]
            )
        ],
        audit_schema
    )

    failure_df = (
        failure_df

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
        failure_df.write

        .format("delta")

        .mode("append")

        .saveAsTable(audit_table)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 21 – Error handling and recovery
# MAGIC
# MAGIC
# MAGIC Step 50.91 – Common project errors

# COMMAND ----------

# MAGIC %md
# MAGIC Step 50.92 – Special recovery: Missing maturity date

# COMMAND ----------

display(
    policy_cleaned_df

    .filter(
        F.col("maturity_date_sk").isNull()
    )

    .select(
        "policy_id",
        "maturity_date_sk",
        "business_policy_status"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Identify non-null date keys missing from Date Dimension:

# COMMAND ----------

missing_date_keys_df = (
    policy_cleaned_df

    .filter(
        F.col("maturity_date_sk").isNotNull()
    )

    .join(
        maturity_date_lookup,

        "maturity_date_sk",

        "left_anti"
    )
)

display(missing_date_keys_df)