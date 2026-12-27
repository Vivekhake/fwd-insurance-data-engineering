# Databricks notebook source
# MAGIC %md
# MAGIC Step 45.9 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime, timezone
import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.10 – Define centralized configuration

# COMMAND ----------

catalog = "insurance_dev"

# Fact Tables

fact_policy = f"{catalog}.mart.fact_policy"

fact_payment = f"{catalog}.mart.fact_premium_payment"

fact_claim = f"{catalog}.mart.fact_claim"

fact_campaign = f"{catalog}.mart.fact_campaign_customer"

fact_activity = f"{catalog}.mart.fact_telecaller_activity"

# Dimension Tables

dim_customer = f"{catalog}.mart.dim_customer"

dim_product = f"{catalog}.mart.dim_product"

dim_agent = f"{catalog}.mart.dim_agent"

dim_date = f"{catalog}.mart.dim_date"

dim_campaign = f"{catalog}.mart.dim_campaign"

dim_telecaller = f"{catalog}.mart.dim_telecaller"

# Target Tables

bus_matrix_table = (
    f"{catalog}.operations.galaxy_bus_matrix"
)

customer_financial_table = (
    f"{catalog}.gold.galaxy_customer_financial_kpis"
)

customer_campaign_table = (
    f"{catalog}.gold.galaxy_customer_campaign_kpis"
)

audit_table = (
    f"{catalog}.operations.galaxy_schema_audit"
)

run_id = str(uuid.uuid4())

start_time = datetime.now(timezone.utc)

print("Run ID:", run_id)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.11 – Validate upstream dependencies

# COMMAND ----------

core_tables = [

    fact_policy,
    fact_payment,
    fact_claim,

    dim_customer,
    dim_product,
    dim_agent,
    dim_date
]

optional_tables = [

    fact_campaign,
    fact_activity,
    dim_campaign,
    dim_telecaller
]

missing_core = []

for table in core_tables:

    if spark.catalog.tableExists(table):

        print("AVAILABLE:", table)

    else:

        missing_core.append(table)

if missing_core:

    raise RuntimeError(
        f"Missing core tables: {missing_core}"
    )

available_optional = [

    table for table in optional_tables

    if spark.catalog.tableExists(table)
]

missing_optional = [

    table for table in optional_tables

    if table not in available_optional
]

print("Optional tables available:", available_optional)

print("Optional tables missing:", missing_optional)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.12 – Read existing Fact and Dimension Tables

# COMMAND ----------

policy_df = spark.table(fact_policy)

payment_df = spark.table(fact_payment)

claim_df = spark.table(fact_claim)

customer_df = spark.table(dim_customer)

product_df = spark.table(dim_product)

agent_df = spark.table(dim_agent)

date_df = spark.table(dim_date)

# COMMAND ----------

fact_datasets = {

    "Policy": policy_df,

    "Payment": payment_df,

    "Claims": claim_df
}

if fact_campaign in available_optional:

    campaign_df = spark.table(fact_campaign)

    fact_datasets["Campaign"] = campaign_df

if fact_activity in available_optional:

    activity_df = spark.table(fact_activity)

    fact_datasets["Telecaller"] = activity_df

for name, df in fact_datasets.items():

    print("=" * 50)

    print("Dataset:", name)

    print("Record count:", df.count())

    df.printSchema()

    display(df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 3 – Schema and grain validation
# MAGIC Step 45.13 – Create reusable column validation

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

    print(f"Schema validation successful: {name}")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.14 – Validate mandatory columns

# COMMAND ----------

validate_columns(

    policy_df,

    [
        "policy_id",
        "customer_sk",
        "annual_premium",
        "monthly_premium",
        "currency",
        "business_policy_status"
    ],

    "Policy Fact"
)

validate_columns(

    payment_df,

    [
        "payment_id",
        "customer_sk",
        "payment_amount",
        "currency"
    ],

    "Premium Payment Fact"
)

validate_columns(

    claim_df,

    [
        "claim_id",
        "customer_sk",
        "claim_amount",
        "currency"
    ],

    "Claims Fact"
)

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

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.15 – Create reusable grain validation

# COMMAND ----------

from functools import reduce

def validate_grain(df, keys, name):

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

    duplicates = (

        df.groupBy(*keys)

        .count()

        .filter(F.col("count") > 1)
    )

    duplicate_count = duplicates.count()

    print("Dataset:", name)

    print("Invalid keys:", invalid_count)

    print("Duplicate groups:", duplicate_count)

    if invalid_count > 0 or duplicate_count > 0:

        display(duplicates.limit(20))

        raise RuntimeError(
            f"Grain validation failed: {name}"
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.16 – Validate Fact Table grain

# COMMAND ----------

validate_grain(

    policy_df,

    ["policy_id"],

    "Policy Fact"
)

validate_grain(

    payment_df,

    ["payment_id"],

    "Payment Fact"
)

validate_grain(

    claim_df,

    ["claim_id"],

    "Claims Fact"
)

validate_grain(

    customer_df,

    ["customer_sk"],

    "Customer Dimension"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Expected output:
# MAGIC
# MAGIC Dataset: Policy Fact
# MAGIC Invalid keys: 0
# MAGIC Duplicate groups: 0
# MAGIC
# MAGIC Dataset: Payment Fact
# MAGIC Invalid keys: 0
# MAGIC Duplicate groups: 0
# MAGIC
# MAGIC Dataset: Claims Fact
# MAGIC Invalid keys: 0
# MAGIC Duplicate groups: 0

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 4 – Implement Conformed Dimensions
# MAGIC Step 45.17 – Prepare shared Customer Dimension lookup

# COMMAND ----------

customer_lookup = customer_df.select(

    "customer_sk",

    "customer_id"
)

display(customer_lookup.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.18 – Prepare current Customer Dimension

# COMMAND ----------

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

    "Current Customer Dimension"
)

display(current_customer_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.19 – Create reusable dimension enrichment function

# COMMAND ----------

def enrich_customer(fact_df, name):

    before_count = fact_df.count()

    result_df = (

        fact_df

        .drop("customer_id")

        .join(

            customer_lookup,

            "customer_sk",

            "left"
        )
    )

    after_count = result_df.count()

    missing_count = (

        result_df

        .filter(F.col("customer_id").isNull())

        .count()
    )

    if before_count != after_count:

        raise RuntimeError(
            f"Join fan-out detected: {name}"
        )

    if missing_count > 0:

        raise RuntimeError(
            f"Missing customer references: {name}, "
            f"Count: {missing_count}"
        )

    print(f"Customer enrichment successful: {name}")

    return result_df

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.20 – Enrich individual Fact Tables

# COMMAND ----------

policy_enriched_df = enrich_customer(

    policy_df,

    "Policy Fact"
)

payment_enriched_df = enrich_customer(

    payment_df,

    "Payment Fact"
)

claim_enriched_df = enrich_customer(

    claim_df,

    "Claims Fact"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 5 – Implement metadata-driven Bus Matrix
# MAGIC Step 45.21 – Configure Fact and Dimension relationships

# COMMAND ----------

relationship_config = [

    # Policy Fact

    (fact_policy, "customer_sk", dim_customer, "customer_sk", True),

    (fact_policy, "product_sk", dim_product, "product_sk", True),

    (fact_policy, "agent_sk", dim_agent, "agent_sk", True),

    (fact_policy, "start_date_sk", dim_date, "date_sk", True),

    (fact_policy, "maturity_date_sk", dim_date, "date_sk", True),

    # Payment Fact

    (fact_payment, "customer_sk", dim_customer, "customer_sk", True),

    (fact_payment, "product_sk", dim_product, "product_sk", True),

    (fact_payment, "agent_sk", dim_agent, "agent_sk", True),

    (fact_payment, "payment_date_sk", dim_date, "date_sk", True),

    # Claims Fact

    (fact_claim, "customer_sk", dim_customer, "customer_sk", True),

    (fact_claim, "product_sk", dim_product, "product_sk", True),

    (fact_claim, "agent_sk", dim_agent, "agent_sk", True),

    (fact_claim, "claim_date_sk", dim_date, "date_sk", True),

    (fact_claim, "approval_date_sk", dim_date, "date_sk", False),

    (fact_claim, "settlement_date_sk", dim_date, "date_sk", False),

    # Campaign Fact

    (fact_campaign, "customer_sk", dim_customer, "customer_sk", True),

    (fact_campaign, "campaign_sk", dim_campaign, "campaign_sk", True),

    (fact_campaign, "conversion_date_sk", dim_date, "date_sk", False),

    # Telecaller Fact

    (fact_activity, "telecaller_sk", dim_telecaller, "telecaller_sk", True),

    (fact_activity, "customer_sk", dim_customer, "customer_sk", False),

    (fact_activity, "campaign_sk", dim_campaign, "campaign_sk", False),

    (fact_activity, "call_date_sk", dim_date, "date_sk", False)
]

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.22 – Create Bus Matrix DataFrame

# COMMAND ----------

bus_schema = """

    fact_table STRING,

    fact_key STRING,

    dimension_table STRING,

    dimension_key STRING,

    is_mandatory BOOLEAN

"""

bus_matrix_df = spark.createDataFrame(

    relationship_config,

    bus_schema
)

display(bus_matrix_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.23 – Publish Bus Matrix metadata

# COMMAND ----------

(

    bus_matrix_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(bus_matrix_table)
)

print("Galaxy Bus Matrix published successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.24 – Implement dynamic referential integrity validation

# COMMAND ----------

def validate_relationship(

    fact_table,

    fact_key,

    dimension_table,

    dimension_key,

    is_mandatory
):

    if not spark.catalog.tableExists(fact_table):

        return "FACT_UNAVAILABLE", 0

    if not spark.catalog.tableExists(dimension_table):

        return "DIMENSION_UNAVAILABLE", 0

    fact_df = spark.table(fact_table)

    dimension_df = spark.table(dimension_table)

    if fact_key not in fact_df.columns:

        if is_mandatory:

            return "MANDATORY_COLUMN_MISSING", 0

        return "OPTIONAL_COLUMN_UNAVAILABLE", 0

    if dimension_key not in dimension_df.columns:

        return "DIMENSION_KEY_MISSING", 0

    validate_grain(

        dimension_df,

        [dimension_key],

        dimension_table
    )

    reference_df = dimension_df.select(

        F.col(dimension_key).alias(fact_key)
    )

    if not is_mandatory:

        fact_df = fact_df.filter(

            F.col(fact_key).isNotNull()
        )

        if fact_df.count() == 0:

            return "OPTIONAL_VALUES_UNAVAILABLE", 0

    missing_count = (

        fact_df.join(

            reference_df,

            fact_key,

            "left_anti"

        ).count()
    )

    if missing_count > 0:

        return "FAILED", missing_count

    return "PASSED", 0

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.25 – Execute dynamic relationship validation

# COMMAND ----------

validation_records = []

for config in relationship_config:

    status, missing_count = validate_relationship(

        *config
    )

    validation_records.append(

        (*config, status, missing_count)
    )

validation_schema = bus_schema + """,

    validation_status STRING,

    missing_reference_count LONG

"""

relationship_report_df = spark.createDataFrame(

    validation_records,

    validation_schema
)

display(relationship_report_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.26 – Apply publication control

# COMMAND ----------

core_fact_names = [

    fact_policy,

    fact_payment,

    fact_claim
]

failed_core_count = (

    relationship_report_df

    .filter(

        F.col("fact_table").isin(core_fact_names)

        &

        F.col("validation_status").isin(

            "FAILED",

            "FACT_UNAVAILABLE",

            "DIMENSION_UNAVAILABLE",

            "MANDATORY_COLUMN_MISSING",

            "DIMENSION_KEY_MISSING"
        )
    )

    .count()
)

if failed_core_count > 0:

    raise RuntimeError(

        "Core Galaxy relationship validation failed"
    )

print("Core relationship validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 6 – Implement Drill Across using PySpark
# MAGIC Step 45.27 – Validate financial measures and currency

# COMMAND ----------

financial_config = [

    (
        policy_enriched_df,
        "annual_premium",
        "Policy"
    ),

    (
        payment_enriched_df,
        "payment_amount",
        "Payment"
    ),

    (
        claim_enriched_df,
        "claim_amount",
        "Claims"
    )
]

for df, amount_column, name in financial_config:

    invalid_count = (

        df.filter(

            F.col(amount_column).isNull()

            | F.col("currency").isNull()

            | (F.trim(F.col("currency")) == "")
        )

        .count()
    )

    if invalid_count > 0:

        raise RuntimeError(

            f"Invalid financial data: {name}, "

            f"Count: {invalid_count}"
        )

    print(f"Financial validation successful: {name}")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.28 – Aggregate Policy Fact

# COMMAND ----------

policy_kpi_df = (

    policy_enriched_df

    .groupBy(

        "customer_id",

        "currency"
    )

    .agg(

        F.count("*").alias("total_policies"),

        F.sum("annual_premium")

        .alias("total_annual_premium"),

        F.sum("monthly_premium")

        .alias("total_monthly_premium"),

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

        ).alias("lapsed_policies")
    )
)

display(policy_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.29 – Aggregate Premium Payment Fact

# COMMAND ----------

payment_kpi_df = (

    payment_enriched_df

    .groupBy(

        "customer_id",

        "currency"
    )

    .agg(

        F.count("*")

        .alias("total_payment_transactions"),

        F.sum("payment_amount")

        .alias("total_recorded_payment_amount")
    )
)

display(payment_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.30 – Aggregate Claims Fact

# COMMAND ----------

claim_kpi_df = (

    claim_enriched_df

    .groupBy(

        "customer_id",

        "currency"
    )

    .agg(

        F.count("*")

        .alias("total_claims"),

        F.sum("claim_amount")

        .alias("total_claim_amount")
    )
)

display(claim_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.31 – Validate common reporting grain

# COMMAND ----------

reporting_keys = [

    "customer_id",

    "currency"
]

validate_grain(

    policy_kpi_df,

    reporting_keys,

    "Policy Aggregation"
)

validate_grain(

    payment_kpi_df,

    reporting_keys,

    "Payment Aggregation"
)

validate_grain(

    claim_kpi_df,

    reporting_keys,

    "Claim Aggregation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.32 – Create common reporting key spine

# COMMAND ----------

customer_currency_spine = (

    policy_kpi_df.select(*reporting_keys)

    .unionByName(

        payment_kpi_df.select(*reporting_keys)
    )

    .unionByName(

        claim_kpi_df.select(*reporting_keys)
    )

    .distinct()
)

validate_grain(

    customer_currency_spine,

    reporting_keys,

    "Customer Currency Spine"
)

display(customer_currency_spine)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.33 – Join aggregated Fact Tables

# COMMAND ----------

galaxy_financial_df = (

    customer_currency_spine

    .join(

        policy_kpi_df,

        reporting_keys,

        "left"
    )

    .join(

        payment_kpi_df,

        reporting_keys,

        "left"
    )

    .join(

        claim_kpi_df,

        reporting_keys,

        "left"
    )
)

assert (

    galaxy_financial_df.count()

    == customer_currency_spine.count()
)

display(galaxy_financial_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.34 – Handle missing business activity

# COMMAND ----------

galaxy_financial_df = galaxy_financial_df.withColumn(

    "has_policy_records",

    F.col("total_policies").isNotNull()

).withColumn(

    "has_payment_records",

    F.col("total_payment_transactions").isNotNull()

).withColumn(

    "has_claim_records",

    F.col("total_claims").isNotNull()
)

# COMMAND ----------

zero_fill_columns = [

    "total_policies",

    "total_annual_premium",

    "total_monthly_premium",

    "active_policies",

    "lapsed_policies",

    "total_payment_transactions",

    "total_recorded_payment_amount",

    "total_claims",

    "total_claim_amount"
]

galaxy_financial_df = galaxy_financial_df.fillna(

    0,

    subset=zero_fill_columns
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.35 – Add current customer information

# COMMAND ----------

galaxy_customer_df = (

    galaxy_financial_df

    .join(

        current_customer_df,

        "customer_id",

        "left"
    )

    .withColumn(

        "current_customer_available",

        F.col("customer_name").isNotNull()
    )
)

validate_grain(

    galaxy_customer_df,

    reporting_keys,

    "Galaxy Customer Financial Report"
)

display(galaxy_customer_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.37 – Implement Campaign Customer aggregation

# COMMAND ----------

campaign_ready = False

if fact_campaign in available_optional:

    campaign_df = spark.table(fact_campaign)

    required_columns = [

        "campaign_id",

        "customer_sk"
    ]

    if all(

        c in campaign_df.columns

        for c in required_columns
    ):

        campaign_enriched_df = enrich_customer(

            campaign_df,

            "Campaign Fact"
        )

        validate_grain(

            campaign_enriched_df,

            ["campaign_id", "customer_id"],

            "Campaign Fact"
        )

        campaign_kpi_df = (

            campaign_enriched_df

            .groupBy("customer_id")

            .agg(

                F.countDistinct("campaign_id")

                .alias("total_campaigns")
            )
        )

        campaign_ready = True

    else:

        print("Campaign Fact required columns unavailable")

else:

    print("Campaign Fact not published")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.38 – Handle unavailable conversion status

# COMMAND ----------

if campaign_ready:

    if "conversion_status" in campaign_enriched_df.columns:

        conversion_df = (

            campaign_enriched_df

            .withColumn(

                "normalized_status",

                F.upper(

                    F.trim("conversion_status")
                )
            )

            .groupBy("customer_id")

            .agg(

                F.sum(

                    F.when(

                        F.col("normalized_status")

                        == "CONVERTED",

                        1

                    ).otherwise(0)

                ).alias("converted_campaigns"),

                F.sum(

                    F.when(

                        F.col("normalized_status").isin(

                            "CONVERTED",

                            "NOT_CONVERTED"
                        ),

                        1

                    ).otherwise(0)

                ).alias("known_final_outcomes")
            )
        )

        campaign_kpi_df = campaign_kpi_df.join(

            conversion_df,

            "customer_id",

            "left"
        )

        campaign_kpi_df = campaign_kpi_df.withColumn(

            "known_outcome_conversion_rate",

            F.when(

                F.col("known_final_outcomes") > 0,

                F.round(

                    F.col("converted_campaigns")

                    / F.col("known_final_outcomes") * 100,

                    2
                )
            )
        )

        campaign_kpi_df = campaign_kpi_df.withColumn(

            "outcome_coverage_pct",

            F.round(

                F.col("known_final_outcomes")

                / F.col("total_campaigns") * 100,

                2
            )
        )

        campaign_kpi_df = campaign_kpi_df.withColumn(

            "converted_campaigns",

            F.when(

                F.col("known_final_outcomes") > 0,

                F.col("converted_campaigns")
            )
        )

    else:

        campaign_kpi_df = (

            campaign_kpi_df

            .withColumn(

                "converted_campaigns",

                F.lit(None).cast("long")
            )

            .withColumn(

                "known_final_outcomes",

                F.lit(0).cast("long")
            )

            .withColumn(

                "known_outcome_conversion_rate",

                F.lit(None).cast("double")
            )

            .withColumn(

                "outcome_coverage_pct",

                F.lit(0.0)
            )
        )

    display(campaign_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.39 – Implement Telecaller performance aggregation

# COMMAND ----------

telecaller_ready = False

if fact_activity in available_optional:

    activity_df = spark.table(fact_activity)

    required_columns = [

        "activity_id",

        "telecaller_sk"
    ]

    if all(

        c in activity_df.columns

        for c in required_columns
    ):

        validate_grain(

            activity_df,

            ["activity_id"],

            "Telecaller Activity Fact"
        )

        telecaller_kpi_df = (

            activity_df

            .groupBy("telecaller_sk")

            .agg(

                F.count("*").alias("total_activities")
            )
        )

        telecaller_ready = True

        display(telecaller_kpi_df)

    else:

        print("Telecaller required columns unavailable")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.40 – Validate customer attribution availability

# COMMAND ----------

if telecaller_ready:

    if "customer_sk" in activity_df.columns:

        total_activities = activity_df.count()

        attributed_activities = (

            activity_df

            .filter(F.col("customer_sk").isNotNull())

            .count()
        )

        print("Total activities:", total_activities)

        print(

            "Activities with customer key:",

            attributed_activities
        )

    else:

        print(

            "Customer attribution unavailable. "

            "Customer-level call reporting blocked."
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 8 – Financial reconciliation
# MAGIC Step 45.41 – Create reusable record comparison

# COMMAND ----------

def validate_same_records(source_df, target_df, name):

    target_df = target_df.select(*source_df.columns)

    missing_count = (

        source_df.exceptAll(target_df).count()
    )

    unexpected_count = (

        target_df.exceptAll(source_df).count()
    )

    if missing_count > 0 or unexpected_count > 0:

        raise RuntimeError(

            f"Reconciliation failed: {name}"
        )

    print(f"Reconciliation successful: {name}")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.42 – Reconcile Policy measures

# COMMAND ----------

source_policy_totals = (

    policy_df

    .groupBy("currency")

    .agg(

        F.count("*").alias("total_policies"),

        F.sum("annual_premium")

        .alias("total_annual_premium")
    )
)

target_policy_totals = (

    galaxy_customer_df

    .filter(F.col("has_policy_records"))

    .groupBy("currency")

    .agg(

        F.sum("total_policies")

        .alias("total_policies"),

        F.sum("total_annual_premium")

        .alias("total_annual_premium")
    )
)

validate_same_records(

    source_policy_totals,

    target_policy_totals,

    "Policy Financial Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.43 – Reconcile Payment measures

# COMMAND ----------

source_payment_totals = (

    payment_df

    .groupBy("currency")

    .agg(

        F.count("*")

        .alias("total_payment_transactions"),

        F.sum("payment_amount")

        .alias("total_recorded_payment_amount")
    )
)

target_payment_totals = (

    galaxy_customer_df

    .filter(F.col("has_payment_records"))

    .groupBy("currency")

    .agg(

        F.sum("total_payment_transactions")

        .alias("total_payment_transactions"),

        F.sum("total_recorded_payment_amount")

        .alias("total_recorded_payment_amount")
    )
)

validate_same_records(

    source_payment_totals,

    target_payment_totals,

    "Payment Financial Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.44 – Reconcile Claims measures

# COMMAND ----------

source_claim_totals = (

    claim_df

    .groupBy("currency")

    .agg(

        F.count("*").alias("total_claims"),

        F.sum("claim_amount")

        .alias("total_claim_amount")
    )
)

target_claim_totals = (

    galaxy_customer_df

    .filter(F.col("has_claim_records"))

    .groupBy("currency")

    .agg(

        F.sum("total_claims")

        .alias("total_claims"),

        F.sum("total_claim_amount")

        .alias("total_claim_amount")
    )
)

validate_same_records(

    source_claim_totals,

    target_claim_totals,

    "Claims Financial Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Expected output:
# MAGIC
# MAGIC Reconciliation successful: Policy Financial Reconciliation
# MAGIC
# MAGIC Reconciliation successful: Payment Financial Reconciliation
# MAGIC
# MAGIC Reconciliation successful: Claims Financial Reconciliation

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 9 – Implement Galaxy Schema using Spark SQL
# MAGIC Step 45.45 – Create Drill Across SQL query

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH policy_agg AS (
# MAGIC
# MAGIC     SELECT
# MAGIC
# MAGIC         c.customer_id,
# MAGIC
# MAGIC         p.currency,
# MAGIC
# MAGIC         COUNT(*) AS total_policies,
# MAGIC
# MAGIC         SUM(p.annual_premium) AS annual_premium
# MAGIC
# MAGIC     FROM insurance_dev.mart.fact_policy p
# MAGIC
# MAGIC     JOIN insurance_dev.mart.dim_customer c
# MAGIC
# MAGIC         ON p.customer_sk = c.customer_sk
# MAGIC
# MAGIC     GROUP BY
# MAGIC
# MAGIC         c.customer_id,
# MAGIC
# MAGIC         p.currency
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC payment_agg AS (
# MAGIC
# MAGIC     SELECT
# MAGIC
# MAGIC         c.customer_id,
# MAGIC
# MAGIC         p.currency,
# MAGIC
# MAGIC         COUNT(*) AS payment_count,
# MAGIC
# MAGIC         SUM(p.payment_amount) AS recorded_payments
# MAGIC
# MAGIC     FROM insurance_dev.mart.fact_premium_payment p
# MAGIC
# MAGIC     JOIN insurance_dev.mart.dim_customer c
# MAGIC
# MAGIC         ON p.customer_sk = c.customer_sk
# MAGIC
# MAGIC     GROUP BY
# MAGIC
# MAGIC         c.customer_id,
# MAGIC
# MAGIC         p.currency
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC claim_agg AS (
# MAGIC
# MAGIC     SELECT
# MAGIC
# MAGIC         c.customer_id,
# MAGIC
# MAGIC         cl.currency,
# MAGIC
# MAGIC         COUNT(*) AS claim_count,
# MAGIC
# MAGIC         SUM(cl.claim_amount) AS claim_amount
# MAGIC
# MAGIC     FROM insurance_dev.mart.fact_claim cl
# MAGIC
# MAGIC     JOIN insurance_dev.mart.dim_customer c
# MAGIC
# MAGIC         ON cl.customer_sk = c.customer_sk
# MAGIC
# MAGIC     GROUP BY
# MAGIC
# MAGIC         c.customer_id,
# MAGIC
# MAGIC         cl.currency
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC reporting_keys AS (
# MAGIC
# MAGIC     SELECT customer_id, currency FROM policy_agg
# MAGIC
# MAGIC     UNION
# MAGIC
# MAGIC     SELECT customer_id, currency FROM payment_agg
# MAGIC
# MAGIC     UNION
# MAGIC
# MAGIC     SELECT customer_id, currency FROM claim_agg
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     k.customer_id,
# MAGIC
# MAGIC     k.currency,
# MAGIC
# MAGIC     COALESCE(p.total_policies, 0) AS total_policies,
# MAGIC
# MAGIC     COALESCE(p.annual_premium, 0) AS annual_premium,
# MAGIC
# MAGIC     COALESCE(pm.payment_count, 0) AS payment_count,
# MAGIC
# MAGIC     COALESCE(pm.recorded_payments, 0) AS recorded_payments,
# MAGIC
# MAGIC     COALESCE(cl.claim_count, 0) AS claim_count,
# MAGIC
# MAGIC     COALESCE(cl.claim_amount, 0) AS claim_amount
# MAGIC
# MAGIC FROM reporting_keys k
# MAGIC
# MAGIC LEFT JOIN policy_agg p
# MAGIC
# MAGIC     ON k.customer_id = p.customer_id
# MAGIC
# MAGIC     AND k.currency = p.currency
# MAGIC
# MAGIC LEFT JOIN payment_agg pm
# MAGIC
# MAGIC     ON k.customer_id = pm.customer_id
# MAGIC
# MAGIC     AND k.currency = pm.currency
# MAGIC
# MAGIC LEFT JOIN claim_agg cl
# MAGIC
# MAGIC     ON k.customer_id = cl.customer_id
# MAGIC
# MAGIC     AND k.currency = cl.currency;

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 10 – Gold Layer publication
# MAGIC Step 45.46 – Publish Customer Financial report

# COMMAND ----------

(

    galaxy_customer_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(customer_financial_table)
)

print("Customer Financial Galaxy report published")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.47 – Publish Campaign report

# COMMAND ----------

if campaign_ready:

    validate_grain(

        campaign_kpi_df,

        ["customer_id"],

        "Customer Campaign Report"
    )

    (

        campaign_kpi_df.write

        .format("delta")

        .mode("overwrite")

        .saveAsTable(customer_campaign_table)
    )

    print("Campaign report published")

else:

    print("Campaign report publication skipped")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.48 – Publish Telecaller report

# COMMAND ----------

telecaller_gold_table = (

    f"{catalog}.gold.galaxy_telecaller_kpis"
)

if telecaller_ready:

    validate_grain(

        telecaller_kpi_df,

        ["telecaller_sk"],

        "Telecaller Report"
    )

    (

        telecaller_kpi_df.write

        .format("delta")

        .mode("overwrite")

        .saveAsTable(telecaller_gold_table)
    )

    print("Telecaller report published")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.49 – Validate published Gold Tables

# COMMAND ----------

validate_same_records(

    galaxy_customer_df,

    spark.table(customer_financial_table),

    "Published Financial Report"
)

if campaign_ready:

    validate_same_records(

        campaign_kpi_df,

        spark.table(customer_campaign_table),

        "Published Campaign Report"
    )

if telecaller_ready:

    validate_same_records(

        telecaller_kpi_df,

        spark.table(telecaller_gold_table),

        "Published Telecaller Report"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 11 – Incremental processing and recovery
# MAGIC Step 45.50 – Understand incremental Galaxy processing

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.51 – Capture existing Delta version

# COMMAND ----------

previous_version = (

    spark.sql(

        f"DESCRIBE HISTORY {customer_financial_table}"
    )

    .orderBy(F.desc("version"))

    .select("version")

    .first()[0]
)

print("Previous version:", previous_version)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.52 – Rerun Gold publication

# COMMAND ----------

(

    galaxy_customer_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(customer_financial_table)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.53 – Validate idempotency

# COMMAND ----------

before_df = (

    spark.read

    .option("versionAsOf", previous_version)

    .table(customer_financial_table)
)

after_df = spark.table(customer_financial_table)

validate_same_records(

    before_df,

    after_df,

    "Galaxy Report Idempotency"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 12 – Audit logging and monitoring
# MAGIC Step 45.54 – Create Galaxy Schema audit table

# COMMAND ----------

spark.sql(f"""

CREATE TABLE IF NOT EXISTS {audit_table} (

    run_id STRING,

    policy_count BIGINT,

    payment_count BIGINT,

    claim_count BIGINT,

    customer_report_count BIGINT,

    campaign_available BOOLEAN,

    telecaller_available BOOLEAN,

    incomplete_relationship_count BIGINT,

    processing_status STRING,

    execution_seconds DOUBLE,

    execution_timestamp TIMESTAMP

)

USING DELTA

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.55 – Determine execution status

# COMMAND ----------

incomplete_relationship_count = (

    relationship_report_df

    .filter(

        F.col("validation_status") != "PASSED"
    )

    .count()
)

if (

    campaign_ready

    and telecaller_ready

    and incomplete_relationship_count == 0

):

    processing_status = "SUCCESS"

else:

    processing_status = "PARTIAL_SUCCESS"

print("Processing status:", processing_status)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.56 – Prepare and publish audit records

# COMMAND ----------

execution_seconds = (

    datetime.now(timezone.utc) - start_time

).total_seconds()

audit_records = [

    (

        run_id,

        policy_df.count(),

        payment_df.count(),

        claim_df.count(),

        galaxy_customer_df.count(),

        campaign_ready,

        telecaller_ready,

        incomplete_relationship_count,

        processing_status,

        execution_seconds
    )
]

audit_schema = """

    run_id STRING,

    policy_count LONG,

    payment_count LONG,

    claim_count LONG,

    customer_report_count LONG,

    campaign_available BOOLEAN,

    telecaller_available BOOLEAN,

    incomplete_relationship_count LONG,

    processing_status STRING,

    execution_seconds DOUBLE

"""

audit_df = (

    spark.createDataFrame(

        audit_records,

        audit_schema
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

display(audit_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 45.57 – Publish relationship validation history

# COMMAND ----------

relationship_audit_table = (

    f"{catalog}.operations.galaxy_relationship_audit"
)

relationship_audit_df = (

    relationship_report_df

    .withColumn("run_id", F.lit(run_id))

    .withColumn(

        "execution_timestamp",

        F.current_timestamp()
    )
)

(

    relationship_audit_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(relationship_audit_table)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 13 – Error handling
# MAGIC Step 45.58 – Common errors and solutions