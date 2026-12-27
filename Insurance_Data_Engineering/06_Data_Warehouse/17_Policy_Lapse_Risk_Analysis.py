# Databricks notebook source
# MAGIC %md
# MAGIC Step 49.6 – Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timezone
import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.7 – Define centralized configuration

# COMMAND ----------

catalog = "insurance_dev"

policy_fact = f"{catalog}.mart.fact_policy"

outstanding_table = (
    f"{catalog}.gold.premium_outstanding"
)

dim_customer = f"{catalog}.mart.dim_customer"
dim_agent = f"{catalog}.mart.dim_agent"
dim_product = f"{catalog}.mart.dim_product"

risk_table = (
    f"{catalog}.gold.policy_lapse_risk"
)

snapshot_table = (
    f"{catalog}.mart.fact_policy_lapse_risk_snapshot"
)

rules_table = (
    f"{catalog}.operations.policy_lapse_risk_rules"
)

audit_table = (
    f"{catalog}.operations.policy_lapse_risk_audit"
)

reporting_date = "2026-12-19"

run_id = str(uuid.uuid4())

start_time = datetime.now(timezone.utc)

rule_version = "PRACTICE_V1"

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 3 – Source validation
# MAGIC
# MAGIC
# MAGIC Step 49.8 – Validate source table availability

# COMMAND ----------

required_tables = [
    policy_fact,
    outstanding_table,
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
# MAGIC Step 49.9 – Read source tables

# COMMAND ----------

policy_df = spark.table(policy_fact)

outstanding_df = spark.table(outstanding_table)

customer_df = spark.table(dim_customer)

agent_df = spark.table(dim_agent)

product_df = spark.table(dim_product)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.10 – Profile source datasets

# COMMAND ----------

source_datasets = {
    "Policy Fact": policy_df,
    "Premium Outstanding": outstanding_df,
    "Customer Dimension": customer_df,
    "Agent Dimension": agent_df,
    "Product Dimension": product_df
}

for name, df in source_datasets.items():

    print(f"\nDataset: {name}")

    print("Record count:", df.count())

    df.printSchema()

# COMMAND ----------

display(policy_df.limit(10))

display(outstanding_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.11 – Validate mandatory columns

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
# MAGIC Step 49.12 – Validate Policy Fact columns

# COMMAND ----------

validate_columns(
    policy_df,
    [
        "policy_id",
        "customer_sk",
        "agent_sk",
        "product_sk",
        "annual_premium",
        "currency",
        "business_policy_status"
    ],
    "Policy Fact"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.13 – Validate Premium Outstanding columns

# COMMAND ----------

validate_columns(
    outstanding_df,
    [
        "schedule_id",
        "policy_id",
        "currency",
        "due_date",
        "reporting_date",
        "expected_amount",
        "outstanding_amount",
        "overdue_days",
        "grace_status",
        "collection_is_verified"
    ],
    "Premium Outstanding"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.14 – Validate reporting date

# COMMAND ----------

available_dates = (
    outstanding_df
    .select("reporting_date")
    .distinct()
)

display(available_dates)

# COMMAND ----------

outstanding_df = (
    outstanding_df
    .filter(
        F.col("reporting_date")
        == F.to_date(F.lit(reporting_date))
    )
)

if outstanding_df.count() == 0:

    raise RuntimeError(
        "Outstanding report unavailable "
        "for selected reporting date"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 4 – Grain validation and data standardization
# MAGIC
# MAGIC
# MAGIC Step 49.15 – Create reusable grain validation function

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

    duplicate_df = (
        df.groupBy(*keys)
        .count()
        .filter("count > 1")
    )

    duplicate_count = duplicate_df.count()

    if invalid_count > 0 or duplicate_count > 0:

        display(duplicate_df)

        raise RuntimeError(
            f"{name}: Grain validation failed. "
            f"Invalid keys: {invalid_count}, "
            f"Duplicate groups: {duplicate_count}"
        )

    print(f"{name}: Grain validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.16 – Standardize Policy Fact

# COMMAND ----------

policy_cleaned_df = (
    policy_df

    .withColumn(
        "policy_id",
        F.trim(F.col("policy_id").cast("string"))
    )

    .withColumn(
        "currency",
        F.upper(F.trim("currency"))
    )

    .withColumn(
        "business_policy_status",
        F.upper(F.trim("business_policy_status"))
    )

    .withColumn(
        "annual_premium",
        F.expr(
            "try_cast(annual_premium AS DECIMAL(20,2))"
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
# MAGIC Step 49.17 – Standardize outstanding records

# COMMAND ----------

outstanding_cleaned_df = (
    outstanding_df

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
        "grace_status",
        F.upper(F.trim("grace_status"))
    )
)

validate_grain(
    outstanding_cleaned_df,
    ["schedule_id"],
    "Premium Outstanding"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.18 – Validate financial data

# COMMAND ----------

invalid_policy_df = (
    policy_cleaned_df

    .filter(
        F.col("annual_premium").isNull()
        | (F.col("annual_premium") < 0)
        | F.col("currency").isNull()
        | (F.col("currency") == "")
    )
)

if invalid_policy_df.count() > 0:

    display(invalid_policy_df)

    raise RuntimeError(
        "Invalid policy financial information"
    )

# COMMAND ----------

invalid_outstanding_df = (
    outstanding_cleaned_df

    .filter(
        F.col("policy_id").isNull()

        | F.col("currency").isNull()

        | (F.col("currency") == "")

        | F.col("due_date").isNull()

        | (F.col("outstanding_amount") < 0)

        | (F.col("overdue_days") < 0)

        | (
            F.col("collection_is_verified")
            .eqNullSafe(F.lit(True))

            & (
                F.col("outstanding_amount").isNull()
                | F.col("overdue_days").isNull()
            )
        )
    )
)

if invalid_outstanding_df.count() > 0:

    display(invalid_outstanding_df)

    raise RuntimeError(
        "Invalid outstanding records"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.19 – Validate policy references

# COMMAND ----------

policy_lookup = (
    policy_cleaned_df
    .select("policy_id", "currency")
)

unmatched_outstanding_df = (
    outstanding_cleaned_df

    .join(
        policy_lookup,
        ["policy_id", "currency"],
        "left_anti"
    )
)

if unmatched_outstanding_df.count() > 0:

    display(unmatched_outstanding_df)

    raise RuntimeError(
        "Outstanding records contain invalid "
        "policy or currency references"
    )

print("Policy reference validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 5 – Policy-level outstanding aggregation
# MAGIC
# MAGIC
# MAGIC Step 49.20 – Understand the aggregation problem

# COMMAND ----------

# MAGIC %md
# MAGIC Suppose we have the following installment records.
# MAGIC
# MAGIC schedule_id	policy_id	Outstanding	Overdue days
# MAGIC
# MAGIC S004	P104	2,500	35
# MAGIC
# MAGIC
# MAGIC S005	P104	2,500	65
# MAGIC
# MAGIC Correct policy-level result:
# MAGIC
# MAGIC Metric	Calculation	Result
# MAGIC
# MAGIC Outstanding	SUM(2500, 2500)	5,000
# MAGIC
# MAGIC Overdue installments	COUNT	2
# MAGIC
# MAGIC Maximum overdue days	MAX(35, 65)	65
# MAGIC
# MAGIC We use MAX for overdue days because adding overdue days together 
# MAGIC
# MAGIC would incorrectly produce 100 days.

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.21 – Create verified installment indicator

# COMMAND ----------

outstanding_prepared_df = (
    outstanding_cleaned_df

    .withColumn(
        "is_verified",
        F.coalesce(
            F.col("collection_is_verified"),
            F.lit(False)
        )
        & F.col("outstanding_amount").isNotNull()
        & F.col("overdue_days").isNotNull()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.22 – Create overdue installment indicator

# COMMAND ----------

outstanding_prepared_df = (
    outstanding_prepared_df

    .withColumn(
        "is_overdue_installment",

        F.when(
            F.col("is_verified")
            & (F.col("outstanding_amount") > 0)
            & (F.col("overdue_days") > 0),
            1
        ).otherwise(0)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.23 – Create unpaid due installment indicator

# COMMAND ----------

outstanding_prepared_df = (
    outstanding_prepared_df

    .withColumn(
        "is_unpaid_due_installment",

        F.when(
            F.col("is_verified")
            & (F.col("outstanding_amount") > 0)
            & (
                F.col("due_date")
                <= F.to_date(F.lit(reporting_date))
            ),
            1
        ).otherwise(0)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.24 – Create grace expiry indicator

# COMMAND ----------

outstanding_prepared_df = (
    outstanding_prepared_df

    .withColumn(
        "is_grace_expired",

        F.when(
            F.col("is_verified")
            & (F.col("outstanding_amount") > 0)
            & (
                F.col("grace_status")
                == "GRACE_PERIOD_EXPIRED"
            ),
            1
        ).otherwise(0)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.25 – Aggregate installments at policy level

# COMMAND ----------

policy_outstanding_agg_df = (
    outstanding_prepared_df

    .groupBy(
        "policy_id",
        "currency"
    )

    .agg(
        F.count("*")
        .alias("total_installments"),

        F.sum(
            F.when(
                F.col("is_verified"),
                F.col("outstanding_amount")
            )
        ).alias("known_outstanding_amount"),

        F.sum(
            F.when(
                F.col("is_verified")
                & (
                    F.col("due_date")
                    <= F.to_date(F.lit(reporting_date))
                ),
                F.col("outstanding_amount")
            ).when(
                F.col("is_verified"),
                F.lit(0)
            )
        ).alias("known_due_outstanding_amount"),

        F.sum(
            F.when(
                F.col("is_verified")
                & (F.col("overdue_days") > 0),
                F.col("outstanding_amount")
            ).when(
                F.col("is_verified"),
                F.lit(0)
            )
        ).alias("known_overdue_amount"),

        F.sum("is_unpaid_due_installment")
        .alias("unpaid_due_installments"),

        F.sum("is_overdue_installment")
        .alias("overdue_installments"),

        F.sum("is_grace_expired")
        .alias("grace_expired_installments"),

        F.max(
            F.when(
                F.col("is_verified"),
                F.col("overdue_days")
            )
        ).alias("max_overdue_days"),

        F.sum(
            F.when(
                ~F.col("is_verified"),
                1
            ).otherwise(0)
        ).alias("unknown_installments"),

        F.min(
            F.when(
                F.col("is_overdue_installment") == 1,
                F.col("due_date")
            )
        ).alias("oldest_overdue_date")
    )
)

display(policy_outstanding_agg_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.26 – Validate aggregated grain

# COMMAND ----------

validate_grain(
    policy_outstanding_agg_df,
    ["policy_id", "currency"],
    "Policy Outstanding Aggregation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 6 – Policy Fact integration
# MAGIC
# MAGIC
# MAGIC Step 49.27 – Perform LEFT JOIN

# COMMAND ----------

policy_risk_base_df = (
    policy_cleaned_df

    .join(
        policy_outstanding_agg_df,
        ["policy_id", "currency"],
        "left"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.28 – Validate join count

# COMMAND ----------

before_count = policy_cleaned_df.count()

after_count = policy_risk_base_df.count()

print("Before join:", before_count)

print("After join:", after_count)

if before_count != after_count:

    raise RuntimeError(
        "Policy count changed after join"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.29 – Identify missing installment information

# COMMAND ----------

policy_risk_base_df = (
    policy_risk_base_df

    .withColumn(
        "has_schedule_records",
        F.col("total_installments").isNotNull()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.30 – Handle missing count values

# COMMAND ----------

policy_risk_base_df = (
    policy_risk_base_df

    .fillna(
        0,
        subset=[
            "total_installments",
            "unpaid_due_installments",
            "overdue_installments",
            "grace_expired_installments",
            "unknown_installments"
        ]
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.31 – Calculate risk data availability

# COMMAND ----------

policy_risk_base_df = (
    policy_risk_base_df

    .withColumn(
        "risk_data_available",

        F.col("has_schedule_records")
        & (F.col("unknown_installments") == 0)
        & F.col("max_overdue_days").isNotNull()
        & F.col("known_due_outstanding_amount")
           .isNotNull()
    )

    .withColumn(
        "total_outstanding_amount",

        F.when(
            F.col("risk_data_available"),
            F.col("known_outstanding_amount")
        )
    )

    .withColumn(
        "total_due_outstanding_amount",

        F.when(
            F.col("risk_data_available"),
            F.col("known_due_outstanding_amount")
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 7 – Configurable business rule engine
# MAGIC
# MAGIC
# MAGIC Step 49.32 – Create risk configuration

# COMMAND ----------

risk_rules = [
    ("LOW", 1, 7, 4),
    ("MEDIUM", 8, 20, 3),
    ("HIGH", 21, 30, 2),
    ("CRITICAL", 31, None, 1)
]

risk_rules_df = spark.createDataFrame(
    risk_rules,
    """
    risk_category STRING,
    min_overdue_days INT,
    max_overdue_days INT,
    priority INT
    """
)

risk_rules_df = (
    risk_rules_df
    .withColumn(
        "rule_version",
        F.lit(rule_version)
    )
)

display(risk_rules_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.33 – Publish versioned rule configuration

# COMMAND ----------

if not spark.catalog.tableExists(rules_table):

    (
        risk_rules_df.write
        .format("delta")
        .saveAsTable(rules_table)
    )

else:

    risk_rules_df.createOrReplaceTempView(
        "risk_rules_staging"
    )

    spark.sql(f"""

        MERGE INTO {rules_table} t

        USING risk_rules_staging s

        ON t.rule_version = s.rule_version

        AND t.risk_category = s.risk_category

        WHEN NOT MATCHED THEN INSERT *

    """)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.34 – Read configured risk thresholds

# COMMAND ----------

configured_rules_df = (
    spark.table(rules_table)

    .filter(
        F.col("rule_version") == rule_version
    )
)

validate_grain(
    configured_rules_df,
    ["rule_version", "risk_category"],
    "Risk Rules"
)

rules = {
    row["risk_category"]: row.asDict()
    for row in configured_rules_df.collect()
}

expected_categories = {
    "LOW", "MEDIUM", "HIGH", "CRITICAL"
}

if set(rules.keys()) != expected_categories:

    raise RuntimeError(
        "Invalid risk configuration"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.35 – Validate threshold continuity

# COMMAND ----------

ordered_rules = [
    rules["LOW"],
    rules["MEDIUM"],
    rules["HIGH"],
    rules["CRITICAL"]
]

next_minimum = 1

for i, rule in enumerate(ordered_rules):

    minimum = rule["min_overdue_days"]

    maximum = rule["max_overdue_days"]

    if minimum != next_minimum:

        raise RuntimeError(
            "Risk threshold gap or overlap"
        )

    if i < 3:

        if maximum is None or maximum < minimum:

            raise RuntimeError(
                "Invalid risk threshold"
            )

        next_minimum = maximum + 1

    elif maximum is not None:

        raise RuntimeError(
            "Critical risk must be open-ended"
        )

print("Risk rule validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 8 – Policy lapse risk classification
# MAGIC
# MAGIC
# MAGIC Step 49.36 – Implement risk classification

# COMMAND ----------

policy_risk_df = (
    policy_risk_base_df

    .withColumn(
        "risk_category",

        F.when(
            F.col("business_policy_status") == "LAPSED",
            "ALREADY_LAPSED"
        )

        .when(
            F.col("business_policy_status")
            .isin("MATURED", "CANCELLED", "EXPIRED"),
            "NOT_APPLICABLE"
        )

        .when(
            F.col("business_policy_status").isNull()
            | (
                F.col("business_policy_status")
                != "ACTIVE"
            ),
            "UNKNOWN_RISK"
        )

        .when(
            ~F.col("risk_data_available"),
            "UNKNOWN_RISK"
        )

        .when(
            F.col("grace_expired_installments") > 0,
            "CRITICAL"
        )

        .when(
            F.col("max_overdue_days")
            >= rules["CRITICAL"]["min_overdue_days"],
            "CRITICAL"
        )

        .when(
            F.col("max_overdue_days")
            >= rules["HIGH"]["min_overdue_days"],
            "HIGH"
        )

        .when(
            F.col("max_overdue_days")
            >= rules["MEDIUM"]["min_overdue_days"],
            "MEDIUM"
        )

        .when(
            F.col("max_overdue_days")
            >= rules["LOW"]["min_overdue_days"],
            "LOW"
        )

        .otherwise("NO_RISK")
    )

    .withColumn(
        "risk_rule_version",
        F.lit(rule_version)
    )

    .withColumn(
        "reporting_date",
        F.to_date(F.lit(reporting_date))
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.37 – Create risk assessment flags

# COMMAND ----------

at_risk_categories = [
    "LOW",
    "MEDIUM",
    "HIGH",
    "CRITICAL"
]

assessed_categories = [
    "NO_RISK",
    "LOW",
    "MEDIUM",
    "HIGH",
    "CRITICAL"
]

policy_risk_df = (
    policy_risk_df

    .withColumn(
        "is_active_policy",
        F.when(
            F.col("business_policy_status") == "ACTIVE",
            1
        ).otherwise(0)
    )

    .withColumn(
        "is_risk_assessed",
        F.when(
            F.col("risk_category")
            .isin(*assessed_categories),
            1
        ).otherwise(0)
    )

    .withColumn(
        "is_at_risk",
        F.when(
            F.col("risk_category")
            .isin(*at_risk_categories),
            1
        ).otherwise(0)
    )

    .withColumn(
        "is_high_priority",
        F.when(
            F.col("risk_category")
            .isin("HIGH", "CRITICAL"),
            1
        ).otherwise(0)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.38 – Calculate annual premium at risk

# COMMAND ----------

policy_risk_df = (
    policy_risk_df

    .withColumn(
        "annual_premium_at_risk",

        F.when(
            F.col("is_at_risk") == 1,
            F.col("annual_premium")
        )

        .when(
            F.col("risk_category") == "UNKNOWN_RISK",
            F.lit(None).cast("decimal(20,2)")
        )

        .otherwise(
            F.lit(0).cast("decimal(20,2)")
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.39 – Generate risk reason

# COMMAND ----------

policy_risk_df = (
    policy_risk_df

    .withColumn(
        "risk_reason",

        F.when(
            F.col("risk_category") == "ALREADY_LAPSED",
            "POLICY_ALREADY_LAPSED"
        )

        .when(
            F.col("risk_category") == "NOT_APPLICABLE",
            "POLICY_NOT_ELIGIBLE"
        )

        .when(
            F.col("risk_category") == "UNKNOWN_RISK",

            F.when(
                F.col("business_policy_status").isNull()
                | (
                    F.col("business_policy_status")
                    != "ACTIVE"
                ),
                "POLICY_STATUS_UNVERIFIED"
            )

            .when(
                ~F.col("has_schedule_records"),
                "SCHEDULE_INFORMATION_MISSING"
            )

            .otherwise(
                "PAYMENT_INFORMATION_INCOMPLETE"
            )
        )

        .when(
            F.col("grace_expired_installments") > 0,
            "GRACE_PERIOD_EXPIRED"
        )

        .when(
            F.col("is_at_risk") == 1,
            "OVERDUE_PREMIUM"
        )

        .otherwise(
            "NO_VERIFIED_OVERDUE_BALANCE"
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.40 – Validate risk classification output

# COMMAND ----------

display(
    policy_risk_df.select(
        "policy_id",
        "business_policy_status",
        "total_outstanding_amount",
        "max_overdue_days",
        "risk_category",
        "risk_reason",
        "annual_premium_at_risk"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 9 – Dimension enrichment
# MAGIC
# MAGIC
# MAGIC Step 49.41 – Prepare Customer Dimension lookup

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
# MAGIC Step 49.42 – Prepare Agent Dimension lookup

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
# MAGIC Step 49.43 – Prepare Product Dimension lookup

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
# MAGIC Step 49.44 – Enrich policy risk records

# COMMAND ----------

policy_risk_enriched_df = (
    policy_risk_df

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
# MAGIC Step 49.45 – Validate dimension relationships

# COMMAND ----------

invalid_dimension_df = (
    policy_risk_enriched_df

    .filter(
        F.col("customer_id").isNull()
        | F.col("agent_id").isNull()
        | F.col("product_id").isNull()
    )
)

if invalid_dimension_df.count() > 0:

    display(invalid_dimension_df)

    raise RuntimeError(
        "Missing dimension references"
    )

validate_grain(
    policy_risk_enriched_df,
    ["policy_id"],
    "Enriched Policy Risk"
)

assert (
    policy_risk_enriched_df.count()
    == policy_cleaned_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 10 – Customer follow-up priority
# MAGIC
# MAGIC
# MAGIC Step 49.46 – Create follow-up priority

# COMMAND ----------

policy_risk_enriched_df = (
    policy_risk_enriched_df

    .withColumn(
        "followup_priority",

        F.when(
            F.col("risk_category") == "CRITICAL",
            rules["CRITICAL"]["priority"]
        )

        .when(
            F.col("risk_category") == "HIGH",
            rules["HIGH"]["priority"]
        )

        .when(
            F.col("risk_category") == "MEDIUM",
            rules["MEDIUM"]["priority"]
        )

        .when(
            F.col("risk_category") == "LOW",
            rules["LOW"]["priority"]
        )

        .when(
            F.col("risk_category") == "NO_RISK",
            5
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.47 – Generate recommended business action

# COMMAND ----------

policy_risk_enriched_df = (
    policy_risk_enriched_df

    .withColumn(
        "recommended_action",

        F.when(
            F.col("risk_category") == "CRITICAL",
            "IMMEDIATE_RETENTION_REVIEW"
        )

        .when(
            F.col("risk_category") == "HIGH",
            "PRIORITY_CUSTOMER_FOLLOWUP"
        )

        .when(
            F.col("risk_category") == "MEDIUM",
            "AGENT_FOLLOWUP"
        )

        .when(
            F.col("risk_category") == "LOW",
            "PAYMENT_REMINDER"
        )

        .when(
            F.col("risk_category") == "UNKNOWN_RISK",
            "VERIFY_PAYMENT_INFORMATION"
        )

        .when(
            F.col("risk_category") == "ALREADY_LAPSED",
            "REINSTATEMENT_REVIEW"
        )

        .when(
            F.col("risk_category") == "NO_RISK",
            "ROUTINE_MONITORING"
        )

        .otherwise("NO_ACTION_REQUIRED")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.48 – Implement follow-up ranking using Window Function

# COMMAND ----------

priority_window = (

    Window

    .partitionBy("currency")

    .orderBy(
        F.col("followup_priority").asc(),

        F.col("max_overdue_days").desc(),

        F.col("total_due_outstanding_amount")
        .desc_nulls_last(),

        F.col("policy_id").asc()
    )
)

# COMMAND ----------

followup_df = (
    policy_risk_enriched_df

    .filter(F.col("is_at_risk") == 1)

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
        "total_due_outstanding_amount",
        "max_overdue_days",
        "risk_category",
        "followup_priority",
        "recommended_action",
        "reporting_date"
    )
)

display(
    followup_df.orderBy(
        "currency",
        "followup_rank"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 11 – Business KPI generation
# MAGIC
# MAGIC
# MAGIC Step 49.49 – Create reusable risk KPI function

# COMMAND ----------

def calculate_risk_kpis(df, keys):

    result = (
        df.groupBy(*keys)

        .agg(
            F.count("*")
            .alias("total_policies"),

            F.sum("is_active_policy")
            .alias("active_policies"),

            F.sum("is_risk_assessed")
            .alias("assessed_policies"),

            F.sum("is_at_risk")
            .alias("at_risk_policies"),

            F.sum("is_high_priority")
            .alias("high_priority_policies"),

            F.sum(
                F.when(
                    F.col("risk_category") == "LOW",
                    1
                ).otherwise(0)
            ).alias("low_risk_policies"),

            F.sum(
                F.when(
                    F.col("risk_category") == "MEDIUM",
                    1
                ).otherwise(0)
            ).alias("medium_risk_policies"),

            F.sum(
                F.when(
                    F.col("risk_category") == "HIGH",
                    1
                ).otherwise(0)
            ).alias("high_risk_policies"),

            F.sum(
                F.when(
                    F.col("risk_category") == "CRITICAL",
                    1
                ).otherwise(0)
            ).alias("critical_risk_policies"),

            F.sum(
                F.when(
                    F.col("risk_category") == "UNKNOWN_RISK",
                    1
                ).otherwise(0)
            ).alias("unknown_risk_policies"),

            F.sum(
                F.when(
                    (F.col("is_active_policy") == 1)
                    & (F.col("is_risk_assessed") == 0),
                    1
                ).otherwise(0)
            ).alias("unassessed_active_policies"),

            F.sum(
                F.when(
                    F.col("is_active_policy") == 1,
                    F.col("known_due_outstanding_amount")
                )
            ).alias("known_active_due_outstanding"),

            F.sum(
                F.when(
                    F.col("is_at_risk") == 1,
                    F.col("annual_premium")
                ).otherwise(0)
            ).alias("known_annual_premium_at_risk")
        )
    )

    return (
        result

        .withColumn(
            "risk_assessment_coverage_pct",

            F.when(
                F.col("active_policies") > 0,

                F.round(
                    F.col("assessed_policies")
                    / F.col("active_policies") * 100,
                    2
                )
            )
        )

        .withColumn(
            "at_risk_policy_pct",

            F.when(
                F.col("assessed_policies") > 0,

                F.round(
                    F.col("at_risk_policies")
                    / F.col("assessed_policies") * 100,
                    2
                )
            )
        )

        .withColumn(
            "total_active_due_outstanding",

            F.when(
                F.col("unassessed_active_policies") == 0,
                F.col("known_active_due_outstanding")
            )
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.50 – Overall lapse risk summary

# COMMAND ----------

risk_summary_df = calculate_risk_kpis(
    policy_risk_enriched_df,
    ["currency", "reporting_date"]
)

display(risk_summary_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.51 – Customer-wise lapse risk

# COMMAND ----------

customer_risk_df = calculate_risk_kpis(
    policy_risk_enriched_df,
    [
        "customer_id",
        "currency",
        "reporting_date"
    ]
)

display(customer_risk_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.52 – Region-wise lapse risk

# COMMAND ----------

region_risk_df = calculate_risk_kpis(
    policy_risk_enriched_df,
    [
        "customer_region",
        "currency",
        "reporting_date"
    ]
)

display(region_risk_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.53 – Agent-wise lapse risk

# COMMAND ----------

agent_risk_df = calculate_risk_kpis(
    policy_risk_enriched_df,
    [
        "agent_id",
        "currency",
        "reporting_date"
    ]
)

display(agent_risk_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.54 – Product-wise lapse risk

# COMMAND ----------

product_risk_df = calculate_risk_kpis(
    policy_risk_enriched_df,
    [
        "product_id",
        "currency",
        "reporting_date"
    ]
)

display(product_risk_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.55 – Risk category distribution

# COMMAND ----------

risk_distribution_df = (
    policy_risk_enriched_df

    .groupBy(
        "risk_category",
        "currency",
        "reporting_date"
    )

    .agg(
        F.count("*")
        .alias("policy_count"),

        F.sum("annual_premium")
        .alias("total_annual_premium"),

        F.sum("known_due_outstanding_amount")
        .alias("known_due_outstanding_amount")
    )
)

display(risk_distribution_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 12 – Financial reconciliation and validation
# MAGIC
# MAGIC
# MAGIC Step 49.56 – Create reusable reconciliation function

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
# MAGIC Step 49.57 – Validate policy count and annual premium

# COMMAND ----------

reconcile(
    policy_cleaned_df.select(
        "policy_id",
        "currency",
        "annual_premium"
    ),

    policy_risk_enriched_df.select(
        "policy_id",
        "currency",
        "annual_premium"
    ),

    "Policy Financial Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.58 – Reconcile outstanding amounts

# COMMAND ----------

source_outstanding_totals = (
    outstanding_prepared_df

    .groupBy(
        "policy_id",
        "currency"
    )

    .agg(
        F.sum(
            F.when(
                F.col("is_verified"),
                F.col("outstanding_amount")
            )
        ).alias("known_outstanding_amount")
    )
)

# COMMAND ----------

target_outstanding_totals = (
    policy_risk_enriched_df

    .filter(F.col("has_schedule_records"))

    .select(
        "policy_id",
        "currency",
        "known_outstanding_amount"
    )
)

reconcile(
    source_outstanding_totals,
    target_outstanding_totals,
    "Outstanding Amount Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.59 – Validate risk category consistency

# COMMAND ----------

invalid_risk_df = (
    policy_risk_enriched_df

    .filter(
        F.col("risk_category").isNull()

        | (
            (F.col("is_at_risk") == 1)
            & (F.col("is_active_policy") != 1)
        )

        | (
            (F.col("is_risk_assessed") == 1)
            & (~F.col("risk_data_available"))
        )

        | (
            (F.col("risk_category") == "NO_RISK")
            & (
                F.col("max_overdue_days") > 0
            )
        )
    )
)

if invalid_risk_df.count() > 0:

    display(invalid_risk_df)

    raise RuntimeError(
        "Risk classification validation failed"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.60 – Validate final reporting grain

# COMMAND ----------

validate_grain(
    policy_risk_enriched_df,
    ["policy_id"],
    "Final Policy Lapse Risk"
)

validate_grain(
    followup_df,
    ["policy_id"],
    "Customer Followup"
)

print("All final validations successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 13 – Gold Layer publication
# MAGIC
# MAGIC
# MAGIC Step 49.61 – Configure Gold output datasets

# COMMAND ----------

gold_outputs = {

    "policy_lapse_risk":
        policy_risk_enriched_df,

    "lapse_risk_summary":
        risk_summary_df,

    "customer_lapse_risk_kpis":
        customer_risk_df,

    "region_lapse_risk_kpis":
        region_risk_df,

    "agent_lapse_risk_kpis":
        agent_risk_df,

    "product_lapse_risk_kpis":
        product_risk_df,

    "lapse_risk_distribution":
        risk_distribution_df,

    "customer_followup_priority":
        followup_df
}

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.62 – Publish Gold Delta tables

# COMMAND ----------

if policy_risk_enriched_df.count() == 0:

    raise RuntimeError(
        "Empty policy risk dataset"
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
# MAGIC Expected output:
# MAGIC
# MAGIC Published: insurance_dev.gold.policy_lapse_risk
# MAGIC
# MAGIC Published: insurance_dev.gold.lapse_risk_summary
# MAGIC
# MAGIC Published: insurance_dev.gold.customer_lapse_risk_kpis
# MAGIC
# MAGIC Published: insurance_dev.gold.region_lapse_risk_kpis
# MAGIC
# MAGIC Published: insurance_dev.gold.agent_lapse_risk_kpis
# MAGIC
# MAGIC Published: insurance_dev.gold.product_lapse_risk_kpis
# MAGIC
# MAGIC Published: insurance_dev.gold.lapse_risk_distribution
# MAGIC
# MAGIC Published: insurance_dev.gold.customer_followup_priority

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.63 – Create SQL reporting query

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     policy_id,
# MAGIC     customer_id,
# MAGIC     agent_id,
# MAGIC     total_due_outstanding_amount,
# MAGIC     max_overdue_days,
# MAGIC     risk_category,
# MAGIC     recommended_action
# MAGIC
# MAGIC FROM insurance_dev.gold.policy_lapse_risk
# MAGIC
# MAGIC WHERE risk_category IN ('HIGH', 'CRITICAL')
# MAGIC
# MAGIC ORDER BY
# MAGIC     followup_priority ASC,
# MAGIC     max_overdue_days DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 14 – Historical risk snapshot
# MAGIC
# MAGIC
# MAGIC Step 49.64 – Understand periodic snapshot

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.65 – Prepare snapshot dataset%md
# MAGIC

# COMMAND ----------

snapshot_df = (
    policy_risk_enriched_df

    .select(
        "policy_id",
        "customer_id",
        "agent_id",
        "currency",
        "reporting_date",
        "business_policy_status",
        "risk_category",
        "risk_reason",
        "risk_rule_version",
        "total_outstanding_amount",
        "total_due_outstanding_amount",
        "max_overdue_days",
        "overdue_installments",
        "annual_premium_at_risk",
        "risk_data_available"
    )
)

validate_grain(
    snapshot_df,
    ["policy_id", "reporting_date"],
    "Policy Risk Snapshot"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.66 – Publish snapshot using Delta MERGE

# COMMAND ----------

if not spark.catalog.tableExists(snapshot_table):

    (
        snapshot_df.write
        .format("delta")
        .saveAsTable(snapshot_table)
    )

else:

    snapshot_df.createOrReplaceTempView(
        "policy_risk_snapshot_staging"
    )

    spark.sql(f"""

        MERGE INTO {snapshot_table} t

        USING policy_risk_snapshot_staging s

        ON t.policy_id = s.policy_id

        AND t.reporting_date = s.reporting_date

        WHEN MATCHED THEN UPDATE SET *

        WHEN NOT MATCHED THEN INSERT *

    """)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.67 – Validate historical snapshot grain

# COMMAND ----------

snapshot_history_df = spark.table(snapshot_table)

validate_grain(
    snapshot_history_df,
    ["policy_id", "reporting_date"],
    "Historical Risk Snapshot"
)

# COMMAND ----------

display(
    snapshot_history_df

    .orderBy(
        "policy_id",
        "reporting_date"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 15 – Risk category transition analysis
# MAGIC
# MAGIC
# MAGIC Step 49.68 – Understand risk transition

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.69 – Assign ordinal risk scores

# COMMAND ----------

def risk_score(column_name):

    return (
        F.when(F.col(column_name) == "NO_RISK", 0)
        .when(F.col(column_name) == "LOW", 1)
        .when(F.col(column_name) == "MEDIUM", 2)
        .when(F.col(column_name) == "HIGH", 3)
        .when(F.col(column_name) == "CRITICAL", 4)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.70 – Retrieve previous risk using LAG

# COMMAND ----------

history_window = (
    Window
    .partitionBy("policy_id")
    .orderBy("reporting_date")
)

risk_transition_df = (
    snapshot_history_df

    .withColumn(
        "previous_risk_category",

        F.lag("risk_category")
        .over(history_window)
    )

    .withColumn(
        "previous_reporting_date",

        F.lag("reporting_date")
        .over(history_window)
    )

    .withColumn(
        "previous_rule_version",

        F.lag("risk_rule_version")
        .over(history_window)
    )

    .withColumn(
        "current_risk_score",
        risk_score("risk_category")
    )

    .withColumn(
        "previous_risk_score",
        risk_score("previous_risk_category")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.71 – Calculate risk transition status

# COMMAND ----------

risk_transition_df = (
    risk_transition_df

    .withColumn(
        "risk_transition",

        F.when(
            F.col("previous_risk_category").isNull(),
            "FIRST_OBSERVATION"
        )

        .when(
            F.col("previous_rule_version")
            != F.col("risk_rule_version"),
            "RULE_VERSION_CHANGED"
        )

        .when(
            F.col("previous_risk_category")
            == F.col("risk_category"),
            "UNCHANGED"
        )

        .when(
            F.col("risk_category") == "ALREADY_LAPSED",
            "POLICY_LAPSED"
        )

        .when(
            F.col("previous_risk_category")
            == "ALREADY_LAPSED",
            "POLICY_STATUS_CHANGED"
        )

        .when(
            F.col("risk_category") == "UNKNOWN_RISK",
            "ASSESSMENT_UNAVAILABLE"
        )

        .when(
            (
                F.col("previous_risk_category")
                == "UNKNOWN_RISK"
            )
            & F.col("current_risk_score").isNotNull(),
            "NEWLY_ASSESSED"
        )

        .when(
            F.col("current_risk_score")
            > F.col("previous_risk_score"),
            "WORSENED"
        )

        .when(
            F.col("current_risk_score")
            < F.col("previous_risk_score"),
            "IMPROVED"
        )

        .otherwise("STATUS_CHANGED")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.72 – Generate transition KPIs

# COMMAND ----------

risk_transition_kpi_df = (
    risk_transition_df

    .groupBy(
        "reporting_date",
        "currency",
        "risk_transition"
    )

    .agg(
        F.count("*")
        .alias("policy_count")
    )
)

display(risk_transition_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.73 – Publish transition Gold table

# COMMAND ----------

(
    risk_transition_kpi_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(
        f"{catalog}.gold.lapse_risk_transition_kpis"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 16 – Incremental processing
# MAGIC
# MAGIC
# MAGIC Step 49.74 – Understand incremental business scenario

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.75 – Identify affected policies

# COMMAND ----------

affected_policy_df = spark.createDataFrame(
    [("P104",)],
    ["policy_id"]
).distinct()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.76 – Recalculate affected policies

# COMMAND ----------

incremental_risk_df = (
    policy_risk_enriched_df

    .join(
        affected_policy_df,
        "policy_id",
        "inner"
    )
)

validate_grain(
    incremental_risk_df,
    ["policy_id"],
    "Incremental Policy Risk"
)

display(incremental_risk_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.77 – Execute Delta MERGE

# COMMAND ----------

target_dates = (
    spark.table(risk_table)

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

incremental_risk_df.createOrReplaceTempView(
    "incremental_policy_risk_staging"
)

spark.sql(f"""

    MERGE INTO {risk_table} t

    USING incremental_policy_risk_staging s

    ON t.policy_id = s.policy_id

    WHEN MATCHED THEN UPDATE SET *

    WHEN NOT MATCHED THEN INSERT *

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 17 – Idempotency testing
# MAGIC
# MAGIC
# MAGIC Step 49.80 – Capture existing Delta version

# COMMAND ----------

previous_version = (
    spark.sql(
        f"DESCRIBE HISTORY {risk_table}"
    )

    .orderBy(F.desc("version"))

    .select("version")

    .first()[0]
)

print("Previous version:", previous_version)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.81 – Rerun incremental MERGE
# MAGIC
# MAGIC
# MAGIC Execute Step 49.77 again without changing the input data.

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.82 – Compare before and after records

# COMMAND ----------

before_df = (
    spark.read

    .option(
        "versionAsOf",
        previous_version
    )

    .table(risk_table)
)

after_df = spark.table(risk_table)

reconcile(
    before_df,
    after_df,
    "Policy Risk Idempotency"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 18 – Audit logging and monitoring
# MAGIC
# MAGIC
# MAGIC Step 49.83 – Create audit table

# COMMAND ----------

spark.sql(f"""

CREATE TABLE IF NOT EXISTS {audit_table} (

    run_id STRING,

    reporting_date DATE,

    rule_version STRING,

    total_policies BIGINT,

    active_policies BIGINT,

    at_risk_policies BIGINT,

    critical_policies BIGINT,

    unknown_risk_policies BIGINT,

    processing_status STRING,

    execution_seconds DOUBLE,

    error_message STRING,

    execution_timestamp TIMESTAMP

)

USING DELTA

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.84 – Calculate audit metrics

# COMMAND ----------

audit_metrics = (
    policy_risk_enriched_df

    .agg(
        F.count("*").alias("total"),

        F.sum("is_active_policy")
        .alias("active"),

        F.sum("is_at_risk")
        .alias("at_risk"),

        F.sum(
            F.when(
                F.col("risk_category") == "CRITICAL",
                1
            ).otherwise(0)
        ).alias("critical"),

        F.sum(
            F.when(
                F.col("risk_category") == "UNKNOWN_RISK",
                1
            ).otherwise(0)
        ).alias("unknown")
    )

    .first()
)

execution_seconds = (
    datetime.now(timezone.utc) - start_time
).total_seconds()

processing_status = (
    "SUCCESS"
    if audit_metrics["unknown"] == 0
    else "PARTIAL_SUCCESS"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.85 – Prepare audit records

# COMMAND ----------

audit_schema = """
    run_id STRING,
    reporting_date STRING,
    rule_version STRING,
    total_policies LONG,
    active_policies LONG,
    at_risk_policies LONG,
    critical_policies LONG,
    unknown_risk_policies LONG,
    processing_status STRING,
    execution_seconds DOUBLE,
    error_message STRING
"""

audit_df = spark.createDataFrame(
    [
        (
            run_id,
            reporting_date,
            rule_version,
            audit_metrics["total"],
            audit_metrics["active"],
            audit_metrics["at_risk"],
            audit_metrics["critical"],
            audit_metrics["unknown"],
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
# MAGIC Step 49.86 – Publish audit records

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
# MAGIC Step 49.87 – Failure audit function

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
                rule_version,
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
# MAGIC Phase 19 – Error handling and recovery
# MAGIC
# MAGIC
# MAGIC Step 49.88 – Common project errors

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.89 – Special recovery: All policies UNKNOWN_RISK

# COMMAND ----------

display(
    policy_risk_enriched_df

    .groupBy(
        "risk_category",
        "risk_reason"
    )

    .count()
)

# COMMAND ----------

display(
    outstanding_cleaned_df

    .groupBy(
        "collection_is_verified",
        "grace_status"
    )

    .count()
)

# COMMAND ----------

display(
    policy_risk_enriched_df

    .filter(
        F.col("risk_category") == "UNKNOWN_RISK"
    )

    .select(
        "policy_id",
        "has_schedule_records",
        "total_installments",
        "unknown_installments",
        "risk_data_available",
        "risk_reason"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 49.94 – Verify created tables

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN insurance_dev.gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     risk_category,
# MAGIC     COUNT(*) AS total_policies
# MAGIC
# MAGIC FROM insurance_dev.gold.policy_lapse_risk
# MAGIC
# MAGIC GROUP BY risk_category;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.policy_lapse_risk_audit
# MAGIC
# MAGIC ORDER BY execution_timestamp DESC;