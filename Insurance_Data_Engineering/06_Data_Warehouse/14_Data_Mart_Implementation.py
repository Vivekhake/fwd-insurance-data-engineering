# Databricks notebook source
# MAGIC %md
# MAGIC Step 46.8 – Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime, timezone
from functools import reduce
import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.9 – Define centralized configuration

# COMMAND ----------

catalog = "insurance_dev"

# Existing Data Warehouse tables

fact_policy = f"{catalog}.mart.fact_policy"

fact_payment = f"{catalog}.mart.fact_premium_payment"

fact_claim = f"{catalog}.mart.fact_claim"

dim_customer = f"{catalog}.mart.dim_customer"

dim_product = f"{catalog}.mart.dim_product"

dim_agent = f"{catalog}.mart.dim_agent"

dim_date = f"{catalog}.mart.dim_date"

dim_telecaller = f"{catalog}.mart.dim_telecaller"

# Existing analytical datasets

star_view = f"{catalog}.mart.vw_policy_star"

galaxy_financial = (
    f"{catalog}.gold.galaxy_customer_financial_kpis"
)

galaxy_campaign = (
    f"{catalog}.gold.galaxy_customer_campaign_kpis"
)

galaxy_telecaller = (
    f"{catalog}.gold.galaxy_telecaller_kpis"
)

# New departmental Data Marts

customer_mart = f"{catalog}.dm_customer.customer_portfolio"

policy_mart = f"{catalog}.dm_policy.policy_details"

premium_mart = f"{catalog}.dm_finance.monthly_premium"

claims_mart = f"{catalog}.dm_claims.claim_summary"

campaign_mart = f"{catalog}.dm_marketing.customer_campaign"

agent_mart = f"{catalog}.dm_sales.agent_performance"

telecaller_mart = f"{catalog}.dm_sales.telecaller_performance"

# Operational tables

audit_table = (
    f"{catalog}.operations.data_mart_audit"
)

config_table = (
    f"{catalog}.operations.data_mart_config"
)

run_id = str(uuid.uuid4())

start_time = datetime.now(timezone.utc)

print("Run ID:", run_id)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.10 – Create department-specific schemas

# COMMAND ----------

mart_schemas = [

    "dm_customer",

    "dm_policy",

    "dm_finance",

    "dm_claims",

    "dm_marketing",

    "dm_sales"
]

for schema in mart_schemas:

    spark.sql(f"""

        CREATE SCHEMA IF NOT EXISTS

        {catalog}.{schema}

    """)

    print(f"Schema available: {catalog}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 3 – Source validation and reusable utilities
# MAGIC Step 46.11 – Validate upstream dependencies

# COMMAND ----------

required_tables = [

    fact_policy,

    fact_payment,

    fact_claim,

    dim_customer,

    dim_product,

    dim_agent,

    dim_date,

    star_view,

    galaxy_financial
]

missing_tables = [

    table for table in required_tables

    if not spark.catalog.tableExists(table)
]

if missing_tables:

    raise RuntimeError(

        f"Missing upstream tables: {missing_tables}"
    )

print("Mandatory dependency validation successful")

# COMMAND ----------

optional_tables = [

    galaxy_campaign,

    galaxy_telecaller,

    dim_telecaller
]

for table in optional_tables:

    print(

        table,

        "AVAILABLE"

        if spark.catalog.tableExists(table)

        else "UNAVAILABLE"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.12 – Read source datasets

# COMMAND ----------

policy_df = spark.table(fact_policy)

payment_df = spark.table(fact_payment)

claim_df = spark.table(fact_claim)

customer_df = spark.table(dim_customer)

agent_df = spark.table(dim_agent)

date_df = spark.table(dim_date)

star_df = spark.table(star_view)

galaxy_df = spark.table(galaxy_financial)

# COMMAND ----------

source_datasets = {

    "Policy": policy_df,

    "Payment": payment_df,

    "Claims": claim_df,

    "Customer": customer_df,

    "Agent": agent_df,

    "Date": date_df,

    "Policy Star": star_df,

    "Galaxy Financial": galaxy_df
}

for name, df in source_datasets.items():

    print("=" * 50)

    print("Dataset:", name)

    print("Count:", df.count())

    df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.13 – Create reusable column validation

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
# MAGIC Step 46.14 – Create reusable grain validation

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

    duplicate_df = (

        df.groupBy(*keys)

        .count()

        .filter(F.col("count") > 1)
    )

    duplicate_count = duplicate_df.count()

    if invalid_count > 0 or duplicate_count > 0:

        display(duplicate_df.limit(20))

        raise RuntimeError(

            f"{name}: Grain validation failed. "

            f"Invalid: {invalid_count}, "

            f"Duplicates: {duplicate_count}"
        )

    print(f"Grain validation successful: {name}")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.15 – Create reusable reconciliation function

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
# MAGIC Step 46.16 – Create financial validation function

# COMMAND ----------

def validate_financial_data(df, amount_columns, name):

    validate_columns(

        df,

        ["currency"] + amount_columns,

        name
    )

    invalid_condition = (

        F.col("currency").isNull()

        | (F.trim("currency") == "")
    )

    for column in amount_columns:

        invalid_condition = (

            invalid_condition

            | F.col(column).isNull()
        )

    invalid_count = (

        df.filter(invalid_condition).count()
    )

    if invalid_count > 0:

        raise RuntimeError(

            f"{name}: Invalid financial records: "

            f"{invalid_count}"
        )

    print(f"Financial validation successful: {name}")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 4 – Customer Data Mart
# MAGIC Step 46.17 – Understand Customer Mart requirements
# MAGIC
# MAGIC Source

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.gold.galaxy_customer_financial_kpis

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.18 – Validate Customer Mart source

# COMMAND ----------

customer_columns = [

    "customer_id",

    "customer_name",

    "current_region",

    "currency",

    "total_policies",

    "active_policies",

    "lapsed_policies",

    "total_annual_premium",

    "total_recorded_payment_amount",

    "total_claims",

    "total_claim_amount"
]

validate_columns(

    galaxy_df,

    customer_columns,

    "Customer Mart Source"
)

validate_grain(

    galaxy_df,

    ["customer_id", "currency"],

    "Galaxy Financial Report"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.19 – Prepare Customer Mart

# COMMAND ----------

customer_mart_df = (

    galaxy_df

    .select(*customer_columns)

    .withColumn(

        "customer_portfolio_category",

        F.when(

            F.col("total_policies") == 0,

            "NO_CURRENT_POLICY"

        ).when(

            F.col("total_policies") == 1,

            "SINGLE_POLICY"

        ).otherwise(

            "MULTI_POLICY"
        )
    )
)

display(customer_mart_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.20 – Validate Customer Mart

# COMMAND ----------

validate_grain(

    customer_mart_df,

    ["customer_id", "currency"],

    "Customer Data Mart"
)

validate_same_records(

    galaxy_df.select(*customer_columns),

    customer_mart_df.select(*customer_columns),

    "Customer Mart Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 5 – Policy Data Mart
# MAGIC Step 46.21 – Understand Policy Mart requirements
# MAGIC
# MAGIC Source

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.mart.vw_policy_star

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.22 – Validate Policy Mart source

# COMMAND ----------

policy_columns = [

    "policy_id",

    "customer_id",

    "customer_region",

    "product_name",

    "product_category",

    "agent_id",

    "business_policy_status",

    "monthly_premium",

    "annual_premium",

    "currency",

    "policy_start_date",

    "policy_maturity_date",

    "remaining_maturity_days"
]

validate_columns(

    star_df,

    policy_columns,

    "Policy Mart Source"
)

validate_grain(

    star_df,

    ["policy_id"],

    "Policy Star Schema"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.23 – Create maturity reporting category

# COMMAND ----------

policy_mart_df = (

    star_df

    .select(*policy_columns)

    .withColumn(

        "maturity_reporting_category",

        F.when(

            F.col("remaining_maturity_days").isNull(),

            "UNKNOWN"

        ).when(

            F.col("remaining_maturity_days") < 0,

            "PAST_MATURITY_DATE"

        ).when(

            F.col("remaining_maturity_days") <= 30,

            "WITHIN_30_DAYS"

        ).when(

            F.col("remaining_maturity_days") <= 90,

            "WITHIN_90_DAYS"

        ).otherwise(

            "ABOVE_90_DAYS"
        )
    )
)

display(policy_mart_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.24 – Validate Policy Mart

# COMMAND ----------

validate_grain(

    policy_mart_df,

    ["policy_id"],

    "Policy Data Mart"
)

validate_same_records(

    policy_df.select(

        "policy_id",

        "monthly_premium",

        "annual_premium",

        "currency"
    ),

    policy_mart_df.select(

        "policy_id",

        "monthly_premium",

        "annual_premium",

        "currency"
    ),

    "Policy Financial Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 6 – Premium Data Mart
# MAGIC Step 46.25 – Understand Finance requirements
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.26 – Validate Premium Fact

# COMMAND ----------

validate_columns(

    payment_df,

    [

        "payment_id",

        "payment_date_sk",

        "payment_amount",

        "currency"
    ],

    "Premium Fact"
)

validate_grain(

    payment_df,

    ["payment_id"],

    "Premium Fact"
)

validate_financial_data(

    payment_df,

    ["payment_amount"],

    "Premium Fact"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.27 – Prepare Date Dimension lookup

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
# MAGIC Step 46.28 – Enrich Premium Fact with payment date

# COMMAND ----------

payment_enriched_df = (

    payment_df.alias("p")

    .join(

        date_lookup.alias("d"),

        F.col("p.payment_date_sk")

        == F.col("d.date_sk"),

        "left"
    )

    .select(

        "p.*",

        F.col("d.full_date")

        .alias("transaction_date")
    )
)

assert (

    payment_enriched_df.count()

    == payment_df.count()
)

missing_dates = (

    payment_enriched_df

    .filter(F.col("transaction_date").isNull())

    .count()
)

if missing_dates > 0:

    raise RuntimeError(

        f"Missing payment dates: {missing_dates}"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.29 – Handle payment status availability

# COMMAND ----------

if "payment_status" in payment_enriched_df.columns:

    payment_enriched_df = (

        payment_enriched_df

        .withColumn(

            "reporting_payment_status",

            F.upper(

                F.trim("payment_status")
            )
        )
    )

else:

    payment_enriched_df = (

        payment_enriched_df

        .withColumn(

            "reporting_payment_status",

            F.lit("UNKNOWN")
        )
    )

# COMMAND ----------

known_statuses = [

    "SUCCESS",

    "SUCCESSFUL",

    "FAILED",

    "PENDING",

    "REFUNDED"
]

payment_enriched_df = (

    payment_enriched_df

    .withColumn(

        "is_status_known",

        F.when(

            F.col("reporting_payment_status")

            .isin(known_statuses),

            1

        ).otherwise(0)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.30 – Create monthly premium aggregation

# COMMAND ----------

premium_mart_df = (

    payment_enriched_df

    .withColumn(

        "payment_month",

        F.trunc("transaction_date", "month")
    )

    .groupBy(

        "payment_month",

        "currency"
    )

    .agg(

        F.count("*")

        .alias("total_transactions"),

        F.sum("payment_amount")

        .alias("recorded_payment_amount"),

        F.sum(

            F.when(

                F.col("reporting_payment_status")

                .isin("SUCCESS", "SUCCESSFUL"),

                F.col("payment_amount")
            )

        ).alias("confirmed_successful_amount"),

        F.sum(

            F.when(

                F.col("is_status_known") == 0,

                F.col("payment_amount")

            ).otherwise(0)

        ).alias("unknown_status_amount"),

        F.sum("is_status_known")

        .alias("known_status_transactions")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.31 – Calculate status coverage

# COMMAND ----------

premium_mart_df = (

    premium_mart_df

    .withColumn(

        "status_coverage_pct",

        F.round(

            F.col("known_status_transactions")

            / F.col("total_transactions") * 100,

            2
        )
    )

    .withColumn(

        "confirmed_successful_amount",

        F.when(

            F.col("known_status_transactions") == 0,

            F.lit(None)

        ).otherwise(

            F.coalesce(

                F.col("confirmed_successful_amount"),

                F.lit(0)
            )
        )
    )
)

display(premium_mart_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.32 – Validate Premium Mart totals

# COMMAND ----------

validate_grain(

    premium_mart_df,

    ["payment_month", "currency"],

    "Premium Data Mart"
)

source_payment_totals = (

    payment_df

    .groupBy("currency")

    .agg(

        F.count("*").alias("transactions"),

        F.sum("payment_amount").alias("amount")
    )
)

target_payment_totals = (

    premium_mart_df

    .groupBy("currency")

    .agg(

        F.sum("total_transactions")

        .alias("transactions"),

        F.sum("recorded_payment_amount")

        .alias("amount")
    )
)

validate_same_records(

    source_payment_totals,

    target_payment_totals,

    "Premium Mart Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 7 – Claims Data Mart
# MAGIC Step 46.33 – Understand Claims department requirements

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.34 – Validate Claims Fact

# COMMAND ----------

validate_columns(

    claim_df,

    [

        "claim_id",

        "claim_status",

        "claim_amount",

        "currency"
    ],

    "Claims Fact"
)

validate_grain(

    claim_df,

    ["claim_id"],

    "Claims Fact"
)

validate_financial_data(

    claim_df,

    ["claim_amount"],

    "Claims Fact"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.35 – Prepare optional claim measures

# COMMAND ----------

claims_prepared_df = claim_df

optional_claim_columns = {

    "approved_amount": "decimal(20,2)",

    "settled_amount": "decimal(20,2)",

    "settlement_days": "double"
}

for column, datatype in optional_claim_columns.items():

    if column not in claims_prepared_df.columns:

        claims_prepared_df = (

            claims_prepared_df

            .withColumn(

                column,

                F.lit(None).cast(datatype)
            )
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.36 – Create Claims Data Mart

# COMMAND ----------

claims_mart_df = (

    claims_prepared_df

    .withColumn(

        "reporting_claim_status",

        F.when(

            F.col("claim_status").isNull()

            | (F.trim("claim_status") == ""),

            "UNKNOWN"

        ).otherwise(

            F.upper(F.trim("claim_status"))
        )
    )

    .groupBy(

        "reporting_claim_status",

        "currency"
    )

    .agg(

        F.count("*").alias("total_claims"),

        F.sum("claim_amount")

        .alias("total_claim_amount"),

        F.sum("approved_amount")

        .alias("recorded_approved_amount"),

        F.sum("settled_amount")

        .alias("recorded_settled_amount"),

        F.avg("settlement_days")

        .alias("avg_settlement_days"),

        F.count("settled_amount")

        .alias("settlement_amount_available_count")
    )
)

display(claims_mart_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.37 – Validate Claims Mart

# COMMAND ----------

validate_grain(

    claims_mart_df,

    ["reporting_claim_status", "currency"],

    "Claims Data Mart"
)

source_claim_totals = (

    claim_df

    .groupBy("currency")

    .agg(

        F.count("*").alias("claims"),

        F.sum("claim_amount").alias("amount")
    )
)

target_claim_totals = (

    claims_mart_df

    .groupBy("currency")

    .agg(

        F.sum("total_claims").alias("claims"),

        F.sum("total_claim_amount").alias("amount")
    )
)

validate_same_records(

    source_claim_totals,

    target_claim_totals,

    "Claims Mart Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 8 – Campaign Data Mart
# MAGIC Step 46.38 – Understand Marketing requirements

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.39 – Prepare Campaign Data Mart

# COMMAND ----------

campaign_ready = False

if spark.catalog.tableExists(galaxy_campaign):

    campaign_source_df = spark.table(galaxy_campaign)

    campaign_columns = [

        "customer_id",

        "total_campaigns",

        "converted_campaigns",

        "known_final_outcomes",

        "known_outcome_conversion_rate",

        "outcome_coverage_pct"
    ]

    validate_columns(

        campaign_source_df,

        campaign_columns,

        "Campaign Source"
    )

    campaign_mart_df = (

        campaign_source_df

        .select(*campaign_columns)

        .withColumn(

            "conversion_reporting_status",

            F.when(

                F.col("known_final_outcomes") == 0,

                "UNAVAILABLE"

            ).when(

                F.col("outcome_coverage_pct") < 100,

                "PARTIAL"

            ).otherwise(

                "AVAILABLE"
            )
        )
    )

    validate_grain(

        campaign_mart_df,

        ["customer_id"],

        "Campaign Data Mart"
    )

    campaign_ready = True

    display(campaign_mart_df)

else:

    print(

        "Campaign Data Mart skipped: "

        "Validated upstream dataset unavailable"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 9 – Agent and Telecaller Data Mart
# MAGIC Step 46.40 – Understand Sales department requirements

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.41 – Prepare Agent Data Mart

# COMMAND ----------

validate_columns(

    star_df,

    [

        "agent_id",

        "policy_id",

        "currency",

        "annual_premium",

        "business_policy_status"
    ],

    "Agent Mart Source"
)

# COMMAND ----------

agent_mart_df = (

    star_df

    .groupBy(

        "agent_id",

        "currency"
    )

    .agg(

        F.count("*")

        .alias("total_policies"),

        F.sum("annual_premium")

        .alias("total_annual_premium"),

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

display(agent_mart_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.42 – Validate Agent Mart

# COMMAND ----------

validate_grain(

    agent_mart_df,

    ["agent_id", "currency"],

    "Agent Data Mart"
)

source_agent_totals = (

    policy_df

    .groupBy("currency")

    .agg(

        F.count("*").alias("policies"),

        F.sum("annual_premium").alias("amount")
    )
)

target_agent_totals = (

    agent_mart_df

    .groupBy("currency")

    .agg(

        F.sum("total_policies").alias("policies"),

        F.sum("total_annual_premium").alias("amount")
    )
)

validate_same_records(

    source_agent_totals,

    target_agent_totals,

    "Agent Mart Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.43 – Prepare Telecaller Data Mart

# COMMAND ----------

telecaller_ready = False

if (

    spark.catalog.tableExists(galaxy_telecaller)

    and spark.catalog.tableExists(dim_telecaller)
):

    telecaller_source_df = spark.table(

        galaxy_telecaller
    )

    telecaller_lookup = spark.table(

        dim_telecaller

    ).select(

        "telecaller_sk",

        "telecaller_id",

        "telecaller_name"
    )

    validate_grain(

        telecaller_lookup,

        ["telecaller_sk"],

        "Telecaller Dimension"
    )

    telecaller_mart_df = (

        telecaller_source_df

        .join(

            telecaller_lookup,

            "telecaller_sk",

            "left"
        )
    )

    if (

        telecaller_mart_df

        .filter(F.col("telecaller_id").isNull())

        .count() > 0
    ):

        raise RuntimeError(

            "Invalid telecaller references"
        )

    validate_grain(

        telecaller_mart_df,

        ["telecaller_sk"],

        "Telecaller Data Mart"
    )

    validate_same_records(

        telecaller_source_df,

        telecaller_mart_df,

        "Telecaller Mart Reconciliation"
    )

    telecaller_ready = True

    display(telecaller_mart_df)

else:

    print("Telecaller Mart source unavailable")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 10 – Metadata-driven Data Mart publication
# MAGIC Step 46.44 – Create Data Mart configuration

# COMMAND ----------

mart_config = [

    (
        "CUSTOMER",
        customer_mart,
        galaxy_financial,
        "customer_id,currency"
    ),

    (
        "POLICY",
        policy_mart,
        star_view,
        "policy_id"
    ),

    (
        "PREMIUM",
        premium_mart,
        fact_payment,
        "payment_month,currency"
    ),

    (
        "CLAIMS",
        claims_mart,
        fact_claim,
        "reporting_claim_status,currency"
    ),

    (
        "CAMPAIGN",
        campaign_mart,
        galaxy_campaign,
        "customer_id"
    ),

    (
        "AGENT",
        agent_mart,
        star_view,
        "agent_id,currency"
    ),

    (
        "TELECALLER",
        telecaller_mart,
        galaxy_telecaller,
        "telecaller_sk"
    )
]

# COMMAND ----------

config_df = spark.createDataFrame(

    mart_config,

    """

    mart_name STRING,

    target_table STRING,

    primary_source STRING,

    reporting_grain STRING

    """
)

config_df = config_df.withColumn(

    "refresh_type",

    F.lit("FULL_SNAPSHOT")
)

(

    config_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(config_table)
)

display(config_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.45 – Create audit table

# COMMAND ----------

spark.sql(f"""

CREATE TABLE IF NOT EXISTS {audit_table} (

    run_id STRING,

    mart_name STRING,

    target_table STRING,

    target_count BIGINT,

    processing_status STRING,

    error_message STRING,

    execution_seconds DOUBLE,

    execution_timestamp TIMESTAMP

)

USING DELTA

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.46 – Create reusable audit logging function

# COMMAND ----------

def write_audit(

    mart_name,

    target_table,

    target_count,

    status,

    error_message,

    execution_seconds
):

    records = [

        (

            run_id,

            mart_name,

            target_table,

            target_count,

            status,

            error_message,

            float(execution_seconds)
        )
    ]

    schema = """

        run_id STRING,

        mart_name STRING,

        target_table STRING,

        target_count LONG,

        processing_status STRING,

        error_message STRING,

        execution_seconds DOUBLE

    """

    audit_df = (

        spark.createDataFrame(records, schema)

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
# MAGIC Step 46.47 – Create reusable Data Mart publication function

# COMMAND ----------

def publish_data_mart(name, df, table, keys):

    mart_start = datetime.now(timezone.utc)

    try:

        validate_grain(df, keys, name)

        source_count = df.count()

        if source_count == 0:

            raise RuntimeError(

                "Empty Data Mart publication blocked"
            )

        (

            df.write

            .format("delta")

            .mode("overwrite")

            .saveAsTable(table)
        )

        target_df = spark.table(table)

        validate_same_records(

            df,

            target_df,

            name
        )

        target_count = target_df.count()

        duration = (

            datetime.now(timezone.utc)

            - mart_start

        ).total_seconds()

        write_audit(

            name,

            table,

            target_count,

            "SUCCESS",

            None,

            duration
        )

        print(f"Published successfully: {table}")

        return True

    except Exception as e:

        duration = (

            datetime.now(timezone.utc)

            - mart_start

        ).total_seconds()

        write_audit(

            name,

            table,

            None,

            "FAILED",

            str(e),

            duration
        )

        print(f"Publication failed: {table}")

        print(str(e))

        return False

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.48 – Prepare publication configuration

# COMMAND ----------

publication_config = [

    (
        "CUSTOMER",
        customer_mart_df,
        customer_mart,
        ["customer_id", "currency"]
    ),

    (
        "POLICY",
        policy_mart_df,
        policy_mart,
        ["policy_id"]
    ),

    (
        "PREMIUM",
        premium_mart_df,
        premium_mart,
        ["payment_month", "currency"]
    ),

    (
        "CLAIMS",
        claims_mart_df,
        claims_mart,
        ["reporting_claim_status", "currency"]
    ),

    (
        "AGENT",
        agent_mart_df,
        agent_mart,
        ["agent_id", "currency"]
    )
]

if campaign_ready:

    publication_config.append(

        (
            "CAMPAIGN",
            campaign_mart_df,
            campaign_mart,
            ["customer_id"]
        )
    )

if telecaller_ready:

    publication_config.append(

        (
            "TELECALLER",
            telecaller_mart_df,
            telecaller_mart,
            ["telecaller_sk"]
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.49 – Execute dynamic Data Mart publication

# COMMAND ----------

failed_marts = []

successful_marts = []

for name, df, table, keys in publication_config:

    result = publish_data_mart(

        name,

        df,

        table,

        keys
    )

    if result:

        successful_marts.append(name)

    else:

        failed_marts.append(name)

print("Successful marts:", successful_marts)

print("Failed marts:", failed_marts)

# COMMAND ----------

if not campaign_ready:

    write_audit(

        "CAMPAIGN",

        campaign_mart,

        None,

        "SKIPPED",

        "Upstream dataset unavailable",

        0
    )

if not telecaller_ready:

    write_audit(

        "TELECALLER",

        telecaller_mart,

        None,

        "SKIPPED",

        "Upstream dataset unavailable",

        0
    )

if failed_marts:

    raise RuntimeError(

        f"Failed Data Marts: {failed_marts}"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 11 – Logical Data Mart using SQL Views
# MAGIC Step 46.50 – Create Finance reporting view

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW
# MAGIC insurance_dev.dm_finance.vw_monthly_premium_report
# MAGIC
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     payment_month,
# MAGIC
# MAGIC     currency,
# MAGIC
# MAGIC     total_transactions,
# MAGIC
# MAGIC     recorded_payment_amount,
# MAGIC
# MAGIC     confirmed_successful_amount,
# MAGIC
# MAGIC     unknown_status_amount,
# MAGIC
# MAGIC     status_coverage_pct
# MAGIC
# MAGIC FROM insurance_dev.dm_finance.monthly_premium;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.51 – Create Policy reporting view

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW
# MAGIC insurance_dev.dm_policy.vw_policy_summary
# MAGIC
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     customer_region,
# MAGIC
# MAGIC     product_category,
# MAGIC
# MAGIC     business_policy_status,
# MAGIC
# MAGIC     currency,
# MAGIC
# MAGIC     COUNT(*) AS total_policies,
# MAGIC
# MAGIC     SUM(annual_premium) AS annual_premium
# MAGIC
# MAGIC FROM insurance_dev.dm_policy.policy_details
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     customer_region,
# MAGIC
# MAGIC     product_category,
# MAGIC
# MAGIC     business_policy_status,
# MAGIC
# MAGIC     currency;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.52 – Create restricted Customer reporting view

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW
# MAGIC insurance_dev.dm_customer.vw_customer_portfolio_summary
# MAGIC
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     customer_id,
# MAGIC
# MAGIC     current_region,
# MAGIC
# MAGIC     currency,
# MAGIC
# MAGIC     total_policies,
# MAGIC
# MAGIC     active_policies,
# MAGIC
# MAGIC     lapsed_policies,
# MAGIC
# MAGIC     total_annual_premium,
# MAGIC
# MAGIC     customer_portfolio_category
# MAGIC
# MAGIC FROM insurance_dev.dm_customer.customer_portfolio;

# COMMAND ----------

# MAGIC %md
# MAGIC hase 12 – Unity Catalog security implementation
# MAGIC Step 46.53 – Understand RBAC

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.55 – Grant Finance department permissions

# COMMAND ----------

# %sql
# GRANT USE CATALOG

# ON CATALOG insurance_dev

# TO `finance_team`;

# COMMAND ----------

# %sql
# GRANT USE SCHEMA

# ON SCHEMA insurance_dev.dm_finance

# TO `finance_team`;

# COMMAND ----------

# %sql
# GRANT SELECT

# ON VIEW
# insurance_dev.dm_finance.vw_monthly_premium_report

# TO `finance_team`;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.56 – Grant Claims department permissions

# COMMAND ----------

# %sql
# GRANT USE CATALOG

# ON CATALOG insurance_dev

# TO `claims_team`;

# COMMAND ----------

# %sql
# GRANT USE SCHEMA

# ON SCHEMA insurance_dev.dm_claims

# TO `claims_team`;

# COMMAND ----------

# %sql
# GRANT SELECT

# ON TABLE insurance_dev.dm_claims.claim_summary

# TO `claims_team`;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.57 – Verify granted permissions

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GRANTS ON SCHEMA insurance_dev.dm_finance;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GRANTS ON VIEW
# MAGIC insurance_dev.dm_finance.vw_monthly_premium_report;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.58 – Understand REVOKE

# COMMAND ----------

# %sql
# REVOKE SELECT

# ON VIEW
# insurance_dev.dm_finance.vw_monthly_premium_report

# FROM `finance_team`;

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 13 – Incremental Data Mart refresh
# MAGIC Step 46.59 – Understand incremental processing

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.60 – Create affected-key demonstration

# COMMAND ----------

affected_keys_df = spark.createDataFrame(

    [

        ("2026-12-01", "SGD")
    ],

    ["payment_month", "currency"]

).withColumn(

    "payment_month",

    F.to_date("payment_month")
)

display(affected_keys_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.61 – Recalculate affected monthly groups

# COMMAND ----------

affected_premium_df = (

    premium_mart_df

    .join(

        affected_keys_df,

        ["payment_month", "currency"],

        "inner"
    )
)

validate_grain(

    affected_premium_df,

    ["payment_month", "currency"],

    "Affected Premium Groups"
)

display(affected_premium_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.62 – Implement incremental MERGE

# COMMAND ----------

premium_incremental_df = (

    affected_keys_df

    .join(

        affected_premium_df,

        ["payment_month", "currency"],

        "left"
    )

    .withColumn(

        "_delete_group",

        F.col("total_transactions").isNull()
    )
)

premium_incremental_df.createOrReplaceTempView(

    "premium_mart_incremental_staging"
)

# COMMAND ----------

target_columns = spark.table(

    premium_mart

).columns

update_expression = ", ".join(

    [

        f"t.{c} = s.{c}"

        for c in target_columns

        if c not in ["payment_month", "currency"]
    ]
)

insert_columns = ", ".join(target_columns)

insert_values = ", ".join(

    [f"s.{c}" for c in target_columns]
)

# COMMAND ----------

spark.sql(f"""

MERGE INTO {premium_mart} t

USING premium_mart_incremental_staging s

ON t.payment_month = s.payment_month

AND t.currency = s.currency

WHEN MATCHED AND s._delete_group = true

THEN DELETE

WHEN MATCHED AND s._delete_group = false

THEN UPDATE SET {update_expression}

WHEN NOT MATCHED AND s._delete_group = false

THEN INSERT ({insert_columns})

VALUES ({insert_values})

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.63 – Validate incremental publication

# COMMAND ----------

published_premium_df = spark.table(premium_mart)

validate_grain(

    published_premium_df,

    ["payment_month", "currency"],

    "Incremental Premium Mart"
)

validate_same_records(

    premium_mart_df,

    published_premium_df,

    "Full vs Incremental Premium Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 14 – Idempotency testing
# MAGIC Step 46.64 – Capture current Delta Table version

# COMMAND ----------

previous_version = (

    spark.sql(f"DESCRIBE HISTORY {premium_mart}")

    .orderBy(F.desc("version"))

    .select("version")

    .first()[0]
)

print("Previous version:", previous_version)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.65 – Rerun the same incremental MERGE

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.66 – Compare previous and current records

# COMMAND ----------

before_df = (

    spark.read

    .option("versionAsOf", previous_version)

    .table(premium_mart)
)

after_df = spark.table(premium_mart)

validate_same_records(

    before_df,

    after_df,

    "Premium Mart Idempotency"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 15 – Audit monitoring and recovery
# MAGIC Step 46.67 – Verify Data Mart audit records

# COMMAND ----------

display(

    spark.table(audit_table)

    .filter(F.col("run_id") == run_id)

    .orderBy("execution_timestamp")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 46.68 – Identify failed Data Marts

# COMMAND ----------

failed_mart_df = (

    spark.table(audit_table)

    .filter(

        (F.col("run_id") == run_id)

        &

        (F.col("processing_status") == "FAILED")
    )

    .select(

        "mart_name",

        "target_table",

        "error_message",

        "execution_timestamp"
    )
)

display(failed_mart_df)