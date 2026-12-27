# Databricks notebook source
# MAGIC %md
# MAGIC Step 47.6 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime, timezone
from functools import reduce
import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.7 – Define centralized configuration

# COMMAND ----------

catalog = "insurance_dev"

# Dimension Tables

dim_customer = f"{catalog}.mart.dim_customer"
dim_date = f"{catalog}.mart.dim_date"

# Fact Tables

fact_policy = f"{catalog}.mart.fact_policy"
fact_payment = f"{catalog}.mart.fact_premium_payment"
fact_claim = f"{catalog}.mart.fact_claim"

fact_campaign = f"{catalog}.mart.fact_campaign_customer"
fact_activity = f"{catalog}.mart.fact_telecaller_activity"

# Existing Gold datasets

galaxy_financial = (
    f"{catalog}.gold.galaxy_customer_financial_kpis"
)

galaxy_campaign = (
    f"{catalog}.gold.galaxy_customer_campaign_kpis"
)

# Target tables

customer_360_table = (
    f"{catalog}.gold.customer_360"
)

customer_financial_table = (
    f"{catalog}.gold.customer_360_financial"
)

audit_table = (
    f"{catalog}.operations.customer_360_audit"
)

run_id = str(uuid.uuid4())

start_time = datetime.now(timezone.utc)

reporting_date = "2026-12-19"

print("Run ID:", run_id)
print("Reporting date:", reporting_date)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.8 – Validate upstream dependencies

# COMMAND ----------

required_tables = [

    dim_customer,
    dim_date,
    fact_policy,
    fact_payment,
    fact_claim,
    galaxy_financial
]

missing_tables = [

    table for table in required_tables

    if not spark.catalog.tableExists(table)
]

if missing_tables:

    raise RuntimeError(
        f"Missing required tables: {missing_tables}"
    )

print("Dependency validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.9 – Read source tables

# COMMAND ----------

customer_df = spark.table(dim_customer)

date_df = spark.table(dim_date)

policy_df = spark.table(fact_policy)

payment_df = spark.table(fact_payment)

claim_df = spark.table(fact_claim)

financial_df = spark.table(galaxy_financial)

# COMMAND ----------

datasets = {

    "Customer": customer_df,
    "Policy": policy_df,
    "Payment": payment_df,
    "Claims": claim_df,
    "Financial": financial_df
}

for name, df in datasets.items():

    print("=" * 50)

    print("Dataset:", name)

    print("Count:", df.count())

    df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 3 – Data quality validation
# MAGIC Step 47.10 – Create reusable column validation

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

    print(f"Column validation successful: {name}")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.11 – Create reusable grain validation

# COMMAND ----------

def validate_grain(df, keys, name):

    validate_columns(df, keys, name)

    invalid_condition = reduce(

        lambda a, b: a | b,

        [

            F.col(c).isNull()

            | (
                F.trim(
                    F.col(c).cast("string")
                ) == ""
            )

            for c in keys
        ]
    )

    invalid_count = (

        df.filter(invalid_condition).count()
    )

    duplicate_count = (

        df.groupBy(*keys)

        .count()

        .filter(F.col("count") > 1)

        .count()
    )

    if invalid_count > 0 or duplicate_count > 0:

        raise RuntimeError(

            f"{name}: Grain validation failed. "

            f"Invalid={invalid_count}, "

            f"Duplicates={duplicate_count}"
        )

    print(f"Grain validation successful: {name}")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.12 – Validate existing Fact Tables

# COMMAND ----------

validate_grain(

    customer_df,
    ["customer_sk"],
    "Customer Dimension"
)

validate_grain(

    policy_df,
    ["policy_id"],
    "Policy Fact"
)

validate_grain(

    payment_df,
    ["payment_id"],
    "Premium Fact"
)

validate_grain(

    claim_df,
    ["claim_id"],
    "Claims Fact"
)

validate_grain(

    financial_df,
    ["customer_id", "currency"],
    "Galaxy Financial"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 4 – Customer profile and SCD Type 2
# MAGIC Step 47.13 – Understand the historical customer problem

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.14 – Extract current customer profile

# COMMAND ----------

validate_columns(

    customer_df,

    [
        "customer_sk",
        "customer_id",
        "customer_name",
        "region",
        "is_active"
    ],

    "Customer Dimension"
)

current_customer_df = (

    customer_df

    .filter(F.col("is_active") == True)

    .select(

        "customer_id",

        "customer_name",

        F.col("region").alias("current_region")
    )
)

validate_grain(

    current_customer_df,

    ["customer_id"],

    "Current Customer Profile"
)

display(current_customer_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.15 – Prepare historical customer lookup

# COMMAND ----------

customer_lookup = customer_df.select(

    "customer_sk",

    "customer_id"
)

validate_grain(

    customer_lookup,

    ["customer_sk"],

    "Historical Customer Lookup"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.16 – Create reusable customer enrichment

# COMMAND ----------

def enrich_customer(df, name):

    validate_columns(

        df,
        ["customer_sk"],
        name
    )

    source_count = df.count()

    enriched_df = (

        df.drop("customer_id")

        .join(

            customer_lookup,

            "customer_sk",

            "left"
        )
    )

    missing_count = (

        enriched_df

        .filter(F.col("customer_id").isNull())

        .count()
    )

    if enriched_df.count() != source_count:

        raise RuntimeError(
            f"Join fan-out detected: {name}"
        )

    if missing_count > 0:

        raise RuntimeError(

            f"Missing customer references: "

            f"{name}, Count: {missing_count}"
        )

    return enriched_df

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.17 – Enrich Fact Tables

# COMMAND ----------

policy_enriched_df = enrich_customer(

    policy_df,
    "Policy Fact"
)

payment_enriched_df = enrich_customer(

    payment_df,
    "Premium Fact"
)

claim_enriched_df = enrich_customer(

    claim_df,
    "Claims Fact"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Concept used: Historical surrogate key lookup followed by business-key aggregation.
# MAGIC Phase 5 – Policy portfolio analytics
# MAGIC Step 47.18 – Validate policy columns

# COMMAND ----------

validate_columns(

    policy_enriched_df,

    [

        "policy_id",
        "customer_id",
        "product_sk",
        "business_policy_status",
        "maturity_date_sk",
        "annual_premium",
        "currency"
    ],

    "Policy Analytics"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.19 – Calculate policy portfolio

# COMMAND ----------

policy_kpi_df = (

    policy_enriched_df

    .groupBy("customer_id")

    .agg(

        F.count("*")

        .alias("total_policies"),

        F.sum(

            F.when(

                F.col("business_policy_status")
                == "ACTIVE",

                1

            ).otherwise(0)

        ).alias("active_policies"),

        F.sum(

            F.when(

                F.col("business_policy_status")
                == "LAPSED",

                1

            ).otherwise(0)

        ).alias("lapsed_policies"),

        F.countDistinct("product_sk")

        .alias("total_insurance_products")
    )
)

display(policy_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.20 – Calculate policy retention indicators

# COMMAND ----------

policy_kpi_df = (

    policy_kpi_df

    .withColumn(

        "active_policy_pct",

        F.when(

            F.col("total_policies") > 0,

            F.round(

                F.col("active_policies")

                / F.col("total_policies") * 100,

                2
            )
        )
    )

    .withColumn(

        "lapsed_policy_pct",

        F.when(

            F.col("total_policies") > 0,

            F.round(

                F.col("lapsed_policies")

                / F.col("total_policies") * 100,

                2
            )
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 6 – Policy maturity analytics
# MAGIC Step 47.21 – Prepare Date Dimension

# COMMAND ----------

date_lookup = date_df.select(

    "date_sk",

    "full_date"
)

validate_grain(

    date_lookup,

    ["date_sk"],

    "Date Dimension"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.22 – Enrich maturity date

# COMMAND ----------

policy_maturity_df = (

    policy_enriched_df

    .join(

        date_lookup.select(

            F.col("date_sk")

            .alias("maturity_date_sk"),

            F.col("full_date")

            .alias("maturity_date")
        ),

        "maturity_date_sk",

        "left"
    )
)

assert (

    policy_maturity_df.count()

    == policy_enriched_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.23 – Calculate remaining maturity days

# COMMAND ----------

policy_maturity_df = (

    policy_maturity_df

    .withColumn(

        "remaining_days",

        F.datediff(

            F.col("maturity_date"),

            F.to_date(F.lit(reporting_date))
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.24 – Calculate upcoming maturity KPIs

# COMMAND ----------

maturity_kpi_df = (

    policy_maturity_df

    .groupBy("customer_id")

    .agg(

        F.sum(

            F.when(

                (
                    F.col("business_policy_status")
                    == "ACTIVE"
                )

                & F.col("remaining_days").between(0, 30),

                1

            ).otherwise(0)

        ).alias("maturity_within_30_days"),

        F.sum(

            F.when(

                (
                    F.col("business_policy_status")
                    == "ACTIVE"
                )

                & F.col("remaining_days").between(0, 90),

                1

            ).otherwise(0)

        ).alias("maturity_within_90_days"),

        F.min(

            F.when(

                (
                    F.col("business_policy_status")
                    == "ACTIVE"
                )

                & (F.col("remaining_days") >= 0),

                F.col("maturity_date")
            )

        ).alias("next_maturity_date"),

        F.sum(

            F.when(

                (
                    F.col("business_policy_status")
                    == "ACTIVE"
                )

                & F.col("maturity_date").isNull(),

                1

            ).otherwise(0)

        ).alias("missing_maturity_date_count")
    )
)

display(maturity_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 7 – Premium payment analytics
# MAGIC Step 47.25 – Validate payment columns

# COMMAND ----------

validate_columns(

    payment_enriched_df,

    [

        "payment_id",

        "customer_id",

        "payment_date_sk",

        "payment_amount",

        "currency"
    ],

    "Premium Analytics"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.26 – Enrich payment transaction date

# COMMAND ----------

payment_history_df = (

    payment_enriched_df

    .join(

        date_lookup.select(

            F.col("date_sk")

            .alias("payment_date_sk"),

            F.col("full_date")

            .alias("transaction_date")
        ),

        "payment_date_sk",

        "left"
    )
)

assert (

    payment_history_df.count()

    == payment_enriched_df.count()
)

if payment_history_df.filter(

    F.col("transaction_date").isNull()

).count() > 0:

    raise RuntimeError("Missing payment dates")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.27 – Filter reporting-date payment records

# COMMAND ----------

payment_history_df = (

    payment_history_df

    .filter(

        F.col("transaction_date")

        <= F.to_date(F.lit(reporting_date))
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.28 – Calculate payment behaviour

# COMMAND ----------

payment_kpi_df = (

    payment_history_df

    .groupBy("customer_id")

    .agg(

        F.count("*")

        .alias("total_payment_transactions"),

        F.min("transaction_date")

        .alias("first_recorded_payment_date"),

        F.max("transaction_date")

        .alias("last_recorded_payment_date")
    )

    .withColumn(

        "days_since_last_payment",

        F.datediff(

            F.to_date(F.lit(reporting_date)),

            F.col("last_recorded_payment_date")
        )
    )
)

display(payment_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 8 – Claims analytics
# MAGIC Step 47.29 – Validate Claims Fact

# COMMAND ----------

validate_columns(

    claim_enriched_df,

    [

        "claim_id",

        "customer_id",

        "claim_status",

        "claim_date_sk",

        "claim_amount",

        "currency"
    ],

    "Claims Analytics"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.30 – Prepare claims history

# COMMAND ----------

claim_history_df = (

    claim_enriched_df

    .join(

        date_lookup.select(

            F.col("date_sk").alias("claim_date_sk"),

            F.col("full_date").alias("claim_event_date")
        ),

        "claim_date_sk",

        "left"
    )
)

assert (

    claim_history_df.count()

    == claim_enriched_df.count()
)

if claim_history_df.filter(

    F.col("claim_event_date").isNull()

).count() > 0:

    raise RuntimeError("Missing claim dates")

claim_history_df = claim_history_df.filter(

    F.col("claim_event_date")

    <= F.to_date(F.lit(reporting_date))
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.31 – Calculate customer claim history

# COMMAND ----------

claims_kpi_df = (

    claim_history_df

    .withColumn(

        "normalized_claim_status",

        F.upper(F.trim("claim_status"))
    )

    .groupBy("customer_id")

    .agg(

        F.count("*").alias("total_claims"),

        F.sum(

            F.when(

                F.col("normalized_claim_status")
                == "APPROVED",

                1

            ).otherwise(0)

        ).alias("approved_claims"),

        F.sum(

            F.when(

                F.col("normalized_claim_status")
                == "PENDING",

                1

            ).otherwise(0)

        ).alias("pending_claims"),

        F.sum(

            F.when(

                F.col("normalized_claim_status")
                == "REJECTED",

                1

            ).otherwise(0)

        ).alias("rejected_claims"),

        F.max("claim_event_date")

        .alias("last_claim_date")
    )
)

display(claims_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 9 – Campaign and Telecaller analytics
# MAGIC Step 47.32 – Prepare campaign engagement

# COMMAND ----------

campaign_available = spark.catalog.tableExists(

    galaxy_campaign
)

if campaign_available:

    campaign_kpi_df = spark.table(

        galaxy_campaign

    ).select(

        "customer_id",

        "total_campaigns",

        "converted_campaigns",

        "known_final_outcomes",

        "outcome_coverage_pct",

        "known_outcome_conversion_rate"
    )

    validate_grain(

        campaign_kpi_df,

        ["customer_id"],

        "Campaign Analytics"
    )

    display(campaign_kpi_df)

else:

    print("Campaign analytics unavailable")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.33 – Validate telecaller customer attribution

# COMMAND ----------

telecaller_available = False

if spark.catalog.tableExists(fact_activity):

    activity_df = spark.table(fact_activity)

    if all(

        c in activity_df.columns

        for c in ["activity_id", "customer_sk"]
    ):

        validate_grain(

            activity_df,

            ["activity_id"],

            "Telecaller Fact"
        )

        attributed_df = (

            activity_df

            .filter(F.col("customer_sk").isNotNull())
        )

        if attributed_df.count() > 0:

            activity_enriched_df = enrich_customer(

                attributed_df,

                "Attributed Telecaller Activities"
            )

            telecaller_kpi_df = (

                activity_enriched_df

                .groupBy("customer_id")

                .agg(

                    F.count("*")

                    .alias("attributed_call_count")
                )
            )

            telecaller_available = True

            display(telecaller_kpi_df)

        print(

            "Total activities:", activity_df.count()
        )

        print(

            "Attributed activities:", attributed_df.count()
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 10 – Customer financial analytics
# MAGIC Step 47.34 – Reuse Galaxy financial report

# COMMAND ----------

financial_columns = [

    "customer_id",

    "currency",

    "total_annual_premium",

    "total_monthly_premium",

    "total_recorded_payment_amount",

    "total_claim_amount"
]

validate_columns(

    financial_df,

    financial_columns,

    "Galaxy Financial Source"
)

customer_financial_df = (

    financial_df.select(*financial_columns)
)

validate_grain(

    customer_financial_df,

    ["customer_id", "currency"],

    "Customer 360 Financial"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.35 – Validate currency separation

# COMMAND ----------

customer_currency_df = (

    customer_financial_df

    .groupBy("customer_id")

    .agg(

        F.countDistinct("currency")

        .alias("currency_count"),

        F.sort_array(

            F.collect_set("currency")

        ).alias("available_currencies")
    )
)

display(customer_currency_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 11 – Customer segmentation
# MAGIC Step 47.36 – Define segmentation rules

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.37 – Calculate active portfolio premium

# COMMAND ----------

active_portfolio_df = (

    policy_enriched_df

    .filter(

        F.col("business_policy_status") == "ACTIVE"
    )

    .groupBy("customer_id")

    .agg(

        F.count("*")

        .alias("active_portfolio_count"),

        F.sum(

            F.when(

                F.col("currency") == "SGD",

                F.col("annual_premium")

            ).otherwise(0)

        ).alias("active_annual_premium_sgd"),

        F.sum(

            F.when(

                F.col("currency").isNull()

                | (F.col("currency") != "SGD"),

                1

            ).otherwise(0)

        ).alias("non_sgd_active_policy_count"),

        F.sum(

            F.when(

                F.col("annual_premium").isNull(),

                1

            ).otherwise(0)

        ).alias("missing_premium_count")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.38 – Implement customer segmentation

# COMMAND ----------

segmentation_df = (

    active_portfolio_df

    .withColumn(

        "customer_segment",

        F.when(

            F.col("missing_premium_count") > 0,

            "UNKNOWN"

        ).when(

            F.col("non_sgd_active_policy_count") > 0,

            "FX_REQUIRED"

        ).when(

            F.col("active_annual_premium_sgd") >= 50000,

            "PLATINUM"

        ).when(

            F.col("active_annual_premium_sgd") >= 25000,

            "GOLD"

        ).when(

            F.col("active_annual_premium_sgd") > 0,

            "SILVER"

        ).otherwise(

            "ZERO_PREMIUM"
        )
    )
)

display(segmentation_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 12 – RFM analysis
# MAGIC Step 47.39 – Understand RFM

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.40 – Calculate RFM metrics

# COMMAND ----------

rfm_source_df = (

    payment_history_df

    .filter(

        F.col("transaction_date")

        >= F.date_sub(

            F.to_date(F.lit(reporting_date)),

            364
        )
    )
)

# COMMAND ----------

rfm_df = (

    rfm_source_df

    .groupBy(

        "customer_id",

        "currency"
    )

    .agg(

        F.max("transaction_date")

        .alias("last_transaction_date"),

        F.count("*")

        .alias("frequency"),

        F.sum("payment_amount")

        .alias("monetary")
    )

    .withColumn(

        "recency",

        F.datediff(

            F.to_date(F.lit(reporting_date)),

            F.col("last_transaction_date")
        )
    )
)

display(rfm_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.41 – Calculate RFM scores

# COMMAND ----------

rfm_df = (

    rfm_df

    .withColumn(

        "r_score",

        F.when(F.col("recency") <= 30, 5)

        .when(F.col("recency") <= 60, 4)

        .when(F.col("recency") <= 90, 3)

        .when(F.col("recency") <= 180, 2)

        .otherwise(1)
    )

    .withColumn(

        "f_score",

        F.when(F.col("frequency") >= 12, 5)

        .when(F.col("frequency") >= 9, 4)

        .when(F.col("frequency") >= 6, 3)

        .when(F.col("frequency") >= 3, 2)

        .otherwise(1)
    )

    .withColumn(

        "m_score",

        F.when(F.col("currency") != "SGD", None)

        .when(F.col("monetary") >= 50000, 5)

        .when(F.col("monetary") >= 25000, 4)

        .when(F.col("monetary") >= 10000, 3)

        .when(F.col("monetary") >= 5000, 2)

        .otherwise(1)
    )

    .withColumn(

        "rfm_score",

        F.concat(

            F.col("r_score"),

            F.col("f_score"),

            F.col("m_score")
        )
    )
)

display(rfm_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 13 – Final Customer 360 transformation
# MAGIC
# MAGIC
# MAGIC Step 47.43 – Validate aggregated dataset grain

# COMMAND ----------

aggregation_config = [

    ("Policy", policy_kpi_df),

    ("Maturity", maturity_kpi_df),

    ("Payment", payment_kpi_df),

    ("Claims", claims_kpi_df),

    ("Currency", customer_currency_df),

    ("Segmentation", segmentation_df)
]

for name, df in aggregation_config:

    validate_grain(

        df,

        ["customer_id"],

        name
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.44 – Join all customer-level datasets

# COMMAND ----------

customer_360_df = current_customer_df

for name, df in aggregation_config:

    before_count = customer_360_df.count()

    customer_360_df = (

        customer_360_df

        .join(

            df,

            "customer_id",

            "left"
        )
    )

    after_count = customer_360_df.count()

    if before_count != after_count:

        raise RuntimeError(

            f"Join fan-out detected: {name}"
        )

display(customer_360_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.45 – Add optional business processes

# COMMAND ----------

if campaign_available:

    customer_360_df = customer_360_df.join(

        campaign_kpi_df,

        "customer_id",

        "left"
    )

else:

    optional_campaign_columns = {

        "total_campaigns": "long",

        "converted_campaigns": "long",

        "known_final_outcomes": "long",

        "outcome_coverage_pct": "double",

        "known_outcome_conversion_rate": "double"
    }

    for column, datatype in optional_campaign_columns.items():

        customer_360_df = (

            customer_360_df

            .withColumn(

                column,

                F.lit(None).cast(datatype)
            )
        )

# COMMAND ----------

if telecaller_available:

    customer_360_df = customer_360_df.join(

        telecaller_kpi_df,

        "customer_id",

        "left"
    )

else:

    customer_360_df = customer_360_df.withColumn(

        "attributed_call_count",

        F.lit(None).cast("long")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.46 – Handle missing activity

# COMMAND ----------

count_columns = [

    "total_policies",

    "active_policies",

    "lapsed_policies",

    "total_insurance_products",

    "total_payment_transactions",

    "total_claims",

    "approved_claims",

    "pending_claims",

    "rejected_claims",

    "maturity_within_30_days",

    "maturity_within_90_days",

    "missing_maturity_date_count",

    "currency_count"
]

customer_360_df = (

    customer_360_df.fillna(

        0,

        subset=count_columns
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.47 – Calculate customer relationship category

# COMMAND ----------

customer_360_df = (

    customer_360_df

    .withColumn(

        "customer_relationship_category",

        F.when(

            F.col("total_policies") == 0,

            "NO_POLICY"

        ).when(

            F.col("active_policies") == 0,

            "NO_ACTIVE_POLICY"

        ).when(

            F.col("total_policies") == 1,

            "SINGLE_POLICY"

        ).otherwise(

            "MULTI_POLICY"
        )
    )

    .withColumn(

        "customer_segment",

        F.when(

            F.col("active_policies") == 0,

            "NO_ACTIVE_POLICY"

        ).otherwise(

            F.coalesce(

                F.col("customer_segment"),

                F.lit("UNKNOWN")
            )
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.48 – Calculate customer attention indicators

# COMMAND ----------

customer_360_df = (

    customer_360_df

    .withColumn(

        "has_lapsed_policy",

        F.col("lapsed_policies") > 0
    )

    .withColumn(

        "has_upcoming_maturity",

        F.col("maturity_within_30_days") > 0
    )

    .withColumn(

        "has_pending_claim",

        F.col("pending_claims") > 0
    )

    .withColumn(

        "requires_relationship_review",

        F.col("has_lapsed_policy")

        | F.col("has_upcoming_maturity")

        | F.col("has_pending_claim")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.49 – Add reporting metadata

# COMMAND ----------

customer_360_df = (

    customer_360_df

    .withColumn(

        "reporting_date",

        F.to_date(F.lit(reporting_date))
    )

    .withColumn(

        "campaign_dataset_available",

        F.lit(campaign_available)
    )

    .withColumn(

        "telecaller_attribution_available",

        F.lit(telecaller_available)
    )
)

display(customer_360_df.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.50 – Integrate RFM with financial dataset

# COMMAND ----------

validate_grain(

    rfm_df,

    ["customer_id", "currency"],

    "RFM Analytics"
)

financial_keys = (

    customer_financial_df

    .select("customer_id", "currency")

    .unionByName(

        rfm_df.select("customer_id", "currency")
    )

    .distinct()
)

customer_financial_df = (

    financial_keys

    .join(

        customer_financial_df,

        ["customer_id", "currency"],

        "left"
    )

    .join(

        rfm_df,

        ["customer_id", "currency"],

        "left"
    )

    .withColumn(

        "financial_scope",

        F.lit("ALL_AVAILABLE_GALAXY_RECORDS")
    )

    .withColumn(

        "rfm_reporting_date",

        F.to_date(F.lit(reporting_date))
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 14 – Final output
# MAGIC
# MAGIC
# MAGIC Step 47.51 – Expected Customer 360 dashboard

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 15 – Final validation and reconciliation
# MAGIC
# MAGIC
# MAGIC Step 47.52 – Validate final reporting grain

# COMMAND ----------

validate_grain(

    customer_360_df,

    ["customer_id"],

    "Final Customer 360"
)

validate_grain(

    customer_financial_df,

    ["customer_id", "currency"],

    "Customer 360 Financial"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.53 – Validate customer coverage

# COMMAND ----------

source_customer_count = current_customer_df.count()

target_customer_count = customer_360_df.count()

print("Source customers:", source_customer_count)

print("Target customers:", target_customer_count)

assert source_customer_count == target_customer_count

# COMMAND ----------

missing_customers = (

    current_customer_df

    .select("customer_id")

    .join(

        customer_360_df.select("customer_id"),

        "customer_id",

        "left_anti"
    )
)

assert missing_customers.count() == 0

print("Customer coverage validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.54 – Validate policy count reconciliation

# COMMAND ----------

current_policy_df = (

    policy_enriched_df

    .join(

        current_customer_df.select("customer_id"),

        "customer_id",

        "left_semi"
    )
)

expected_policy_count = current_policy_df.count()

actual_policy_count = (

    customer_360_df

    .agg(F.sum("total_policies"))

    .first()[0]
)

assert expected_policy_count == actual_policy_count

print("Policy count reconciliation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.55 – Validate financial reconciliation

# COMMAND ----------

def validate_same_records(source_df, target_df, name):

    target_df = target_df.select(*source_df.columns)

    if (

        source_df.exceptAll(target_df).count() > 0

        or target_df.exceptAll(source_df).count() > 0
    ):

        raise RuntimeError(

            f"Reconciliation failed: {name}"
        )

    print(f"Reconciliation successful: {name}")

# COMMAND ----------

amount_columns = [

    "total_annual_premium",

    "total_monthly_premium",

    "total_recorded_payment_amount",

    "total_claim_amount"
]

source_totals = (

    financial_df

    .groupBy("currency")

    .agg(

        *[

            F.sum(c).alias(c)

            for c in amount_columns
        ]
    )
)

target_totals = (

    customer_financial_df

    .join(

        financial_df.select(

            "customer_id",

            "currency"
        ),

        ["customer_id", "currency"],

        "left_semi"
    )

    .groupBy("currency")

    .agg(

        *[

            F.sum(c).alias(c)

            for c in amount_columns
        ]
    )
)

validate_same_records(

    source_totals,

    target_totals,

    "Customer 360 Financial Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 16 – Gold Layer publication
# MAGIC
# MAGIC
# MAGIC Step 47.56 – Publish Customer 360

# COMMAND ----------

if customer_360_df.count() == 0:

    raise RuntimeError(

        "Empty Customer 360 publication blocked"
    )

(

    customer_360_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(customer_360_table)
)

print("Customer 360 published successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.57 – Publish Customer Financial dataset

# COMMAND ----------

(

    customer_financial_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(customer_financial_table)
)

print("Customer 360 Financial published successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.58 – Validate published tables

# COMMAND ----------

validate_same_records(

    customer_360_df,

    spark.table(customer_360_table),

    "Published Customer 360"
)

validate_same_records(

    customer_financial_df,

    spark.table(customer_financial_table),

    "Published Customer Financial"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.59 – Query Customer 360 using SQL

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     customer_id,
# MAGIC
# MAGIC     customer_name,
# MAGIC
# MAGIC     current_region,
# MAGIC
# MAGIC     total_policies,
# MAGIC
# MAGIC     active_policies,
# MAGIC
# MAGIC     lapsed_policies,
# MAGIC
# MAGIC     customer_segment,
# MAGIC
# MAGIC     total_claims
# MAGIC
# MAGIC FROM insurance_dev.gold.customer_360
# MAGIC
# MAGIC ORDER BY total_policies DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.60 – Region-wise customer segmentation

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     current_region,
# MAGIC
# MAGIC     customer_segment,
# MAGIC
# MAGIC     COUNT(*) AS total_customers,
# MAGIC
# MAGIC     SUM(active_policies) AS active_policies,
# MAGIC
# MAGIC     SUM(lapsed_policies) AS lapsed_policies
# MAGIC
# MAGIC FROM insurance_dev.gold.customer_360
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     current_region,
# MAGIC
# MAGIC     customer_segment
# MAGIC
# MAGIC ORDER BY total_customers DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.61 – Identify customers requiring attention

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     customer_id,
# MAGIC
# MAGIC     customer_name,
# MAGIC
# MAGIC     lapsed_policies,
# MAGIC
# MAGIC     pending_claims,
# MAGIC
# MAGIC     next_maturity_date
# MAGIC
# MAGIC FROM insurance_dev.gold.customer_360
# MAGIC
# MAGIC WHERE requires_relationship_review = true;

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 17 – Incremental Customer 360 processing
# MAGIC
# MAGIC
# MAGIC Step 47.62 – Understand incremental business scenario

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC Step 47.63 – Create affected customer keys

# COMMAND ----------

affected_customers_df = spark.createDataFrame(

    [

        ("C101",),

        ("C102",),

        ("C103",)
    ],

    ["customer_id"]
).distinct()

display(affected_customers_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.64 – Prepare incremental records

# COMMAND ----------

incremental_customer_df = (

    affected_customers_df

    .join(

        customer_360_df,

        "customer_id",

        "left"
    )

    .withColumn(

        "_delete_customer",

        F.col("reporting_date").isNull()
    )
)

validate_grain(

    incremental_customer_df,

    ["customer_id"],

    "Incremental Customer 360"
)

incremental_customer_df.createOrReplaceTempView(

    "customer_360_incremental_staging"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.65 – Execute Delta MERGE

# COMMAND ----------

target_columns = spark.table(

    customer_360_table

).columns

update_expression = ", ".join(

    [

        f"t.{c} = s.{c}"

        for c in target_columns

        if c != "customer_id"
    ]
)

insert_columns = ", ".join(target_columns)

insert_values = ", ".join(

    [f"s.{c}" for c in target_columns]
)

# COMMAND ----------

spark.sql(f"""

MERGE INTO {customer_360_table} t

USING customer_360_incremental_staging s

ON t.customer_id = s.customer_id

WHEN MATCHED AND s._delete_customer = true

THEN DELETE

WHEN MATCHED AND s._delete_customer = false

THEN UPDATE SET {update_expression}

WHEN NOT MATCHED AND s._delete_customer = false

THEN INSERT ({insert_columns})

VALUES ({insert_values})

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.66 – Understand date-driven incremental changes

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.67 – Validate incremental output

# COMMAND ----------

validate_same_records(

    customer_360_df,

    spark.table(customer_360_table),

    "Incremental Customer 360 Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 18 – Idempotency testing
# MAGIC Step 47.68 – Capture current Delta version

# COMMAND ----------

previous_version = (

    spark.sql(

        f"DESCRIBE HISTORY {customer_360_table}"
    )

    .orderBy(F.desc("version"))

    .select("version")

    .first()[0]
)

print("Previous version:", previous_version)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.69 – Rerun incremental MERGE

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.70 – Compare previous and current records

# COMMAND ----------

before_df = (

    spark.read

    .option("versionAsOf", previous_version)

    .table(customer_360_table)
)

after_df = spark.table(customer_360_table)

validate_same_records(

    before_df,

    after_df,

    "Customer 360 Idempotency"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 19 – Customer data security
# MAGIC
# MAGIC
# MAGIC Step 47.71 – Identify sensitive attributes

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.72 – Create restricted analytical View

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW
# MAGIC insurance_dev.gold.vw_customer_360_summary
# MAGIC
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     current_region,
# MAGIC
# MAGIC     customer_segment,
# MAGIC
# MAGIC     COUNT(*) AS total_customers,
# MAGIC
# MAGIC     SUM(total_policies) AS total_policies,
# MAGIC
# MAGIC     SUM(active_policies) AS active_policies,
# MAGIC
# MAGIC     SUM(lapsed_policies) AS lapsed_policies
# MAGIC
# MAGIC FROM insurance_dev.gold.customer_360
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     current_region,
# MAGIC
# MAGIC     customer_segment
# MAGIC
# MAGIC HAVING COUNT(*) >= 5;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.73 – Unity Catalog permissions

# COMMAND ----------

# %sql
# GRANT USE CATALOG

# ON CATALOG insurance_dev

# TO `analytics_team`;

# COMMAND ----------

# %sql
# GRANT USE SCHEMA

# ON SCHEMA insurance_dev.gold

# TO `analytics_team`;

# COMMAND ----------

# %sql
# GRANT SELECT

# ON VIEW insurance_dev.gold.vw_customer_360_summary

# TO `analytics_team`;

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 20 – Audit logging and monitoring
# MAGIC
# MAGIC
# MAGIC
# MAGIC Step 47.74 – Create audit table

# COMMAND ----------

spark.sql(f"""

CREATE TABLE IF NOT EXISTS {audit_table} (

    run_id STRING,

    reporting_date DATE,

    source_customer_count BIGINT,

    target_customer_count BIGINT,

    financial_record_count BIGINT,

    campaign_available BOOLEAN,

    telecaller_available BOOLEAN,

    processing_status STRING,

    execution_seconds DOUBLE,

    execution_timestamp TIMESTAMP

)

USING DELTA

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 47.75 – Prepare audit records

# COMMAND ----------

execution_seconds = (

    datetime.now(timezone.utc) - start_time

).total_seconds()

processing_status = (

    "SUCCESS"

    if campaign_available and telecaller_available

    else "PARTIAL_SUCCESS"
)

audit_records = [

    (

        run_id,

        reporting_date,

        current_customer_df.count(),

        customer_360_df.count(),

        customer_financial_df.count(),

        campaign_available,

        telecaller_available,

        processing_status,

        execution_seconds
    )
]

audit_schema = """

    run_id STRING,

    reporting_date STRING,

    source_customer_count LONG,

    target_customer_count LONG,

    financial_record_count LONG,

    campaign_available BOOLEAN,

    telecaller_available BOOLEAN,

    processing_status STRING,

    execution_seconds DOUBLE

"""

audit_df = (

    spark.createDataFrame(

        audit_records,

        audit_schema
    )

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
# MAGIC Step 47.76 – Publish audit records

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
# MAGIC Step 47.77 – Monitor execution history

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.customer_360_audit
# MAGIC
# MAGIC ORDER BY execution_timestamp DESC;