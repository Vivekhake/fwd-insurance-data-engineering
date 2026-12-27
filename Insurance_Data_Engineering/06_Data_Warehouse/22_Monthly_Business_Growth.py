# Databricks notebook source
# MAGIC %md
# MAGIC Import required libraries and configure the reporting period
# MAGIC
# MAGIC
# MAGIC Cell 1 – Configuration

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from functools import reduce
from uuid import uuid4
from datetime import date

CATALOG = "insurance_dev"

MART = f"{CATALOG}.mart"
GOLD = f"{CATALOG}.gold"
OPS = f"{CATALOG}.operations"

TARGET_TABLE = f"{GOLD}.monthly_business_kpis"
AUDIT_TABLE = f"{OPS}.business_growth_audit"

RUN_ID = str(uuid4())

REPORT_START = "2025-01-01"
REPORT_END = "2026-11-01"

REPORT_CURRENCIES = ["SGD"]

print("Run ID:", RUN_ID)
print("Reporting period:", REPORT_START, REPORT_END)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 2 – Source discovery

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {MART}"))

display(spark.sql(f"SHOW TABLES IN {GOLD}"))

# COMMAND ----------

# MAGIC %md
# MAGIC Create reusable source functions.

# COMMAND ----------

def resolve_table(*candidates):

    for table in candidates:

        if spark.catalog.tableExists(table):
            return table

    raise RuntimeError(
        f"No matching source table found: {candidates}"
    )


def require_columns(df, columns, source_name):

    missing = [
        c for c in columns
        if c not in df.columns
    ]

    if missing:

        raise RuntimeError(
            f"{source_name}: Missing columns {missing}"
        )


def validate_grain(df, keys, source_name):

    require_columns(df, keys, source_name)

    invalid_condition = reduce(
        lambda a, b: a | b,
        [F.col(k).isNull() for k in keys]
    )

    if df.filter(invalid_condition).limit(1).count():

        raise RuntimeError(
            f"{source_name}: NULL grain key"
        )

    duplicates = (
        df.groupBy(*keys)
          .count()
          .filter(F.col("count") > 1)
    )

    if duplicates.limit(1).count():

        display(duplicates)

        raise RuntimeError(
            f"{source_name}: Duplicate grain detected"
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 3 – Resolve and inspect source tables

# COMMAND ----------

POLICY_TABLE = resolve_table(
    f"{MART}.fact_policy"
)

PAYMENT_TABLE = resolve_table(
    f"{MART}.fact_premium_payment"
)

CLAIM_TABLE = resolve_table(
    f"{MART}.fact_claim",
    f"{MART}.fact_claims"
)

DATE_TABLE = resolve_table(
    f"{MART}.dim_date"
)

for table in [
    POLICY_TABLE,
    PAYMENT_TABLE,
    CLAIM_TABLE,
    DATE_TABLE
]:

    print("\nSource table:", table)

    spark.table(table).printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC 54.7 – Create reusable monthly aggregation functions
# MAGIC
# MAGIC
# MAGIC Cell 4 – Date dimension, aggregation and currency utilities

# COMMAND ----------

def get_date_dimension():

    df = spark.table(DATE_TABLE)

    require_columns(
        df,
        ["date_sk", "full_date"],
        DATE_TABLE
    )

    validate_grain(
        df,
        ["date_sk"],
        DATE_TABLE
    )

    return df.select(
        F.col("date_sk").alias("_date_key"),
        F.col("full_date").cast("date").alias("_event_date")
    )


def attach_month(df, date_key):

    require_columns(
        df,
        [date_key],
        "Fact table"
    )

    result = df.join(
        get_date_dimension(),
        df[date_key] == F.col("_date_key"),
        "left"
    )

    invalid_dates = result.filter(
        F.col("_event_date").isNull()
    )

    if invalid_dates.limit(1).count():

        raise RuntimeError(
            f"Unmatched date dimension key: {date_key}"
        )

    return (
        result
        .withColumn(
            "month",
            F.trunc("_event_date", "month")
        )
        .drop("_date_key", "_event_date")
        .filter(
            F.col("month").between(
                F.lit(REPORT_START).cast("date"),
                F.lit(REPORT_END).cast("date")
            )
        )
    )


def normalize_currency(df):

    if "currency" not in df.columns:

        df = df.withColumn(
            "currency",
            F.lit(None).cast("string")
        )

    return df.withColumn(
        "currency",
        F.upper(F.trim(F.col("currency")))
    )


def valid_currency():

    return F.coalesce(
        F.col("currency").rlike("^[A-Z]{3}$")
        & ~F.col("currency").isin("UNK", "XXX"),
        F.lit(False)
    )


def strict_sum(column):

    amount = F.expr(
        f"try_cast(`{column}` as decimal(28, 4))"
    )

    return F.when(
        F.count(amount) == F.count("*"),
        F.sum(amount)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 5 – Dynamic KPI generation

# COMMAND ----------

def aggregate_kpis(
    df,
    definitions,
    monetary=False,
    segment_type="ALL"
):

    if "segment_key" not in df.columns:

        df = df.withColumn(
            "segment_key",
            F.lit("ALL")
        )

    if monetary:

        df = normalize_currency(df).filter(
            valid_currency()
        )

    else:

        df = df.withColumn(
            "currency",
            F.lit("ALL")
        )

    keys = [
        "month",
        "currency",
        "segment_key"
    ]

    aggregations = [
        expression.alias(name)
        for name, (expression, kind, unit)
        in definitions.items()
    ]

    aggregated = df.groupBy(*keys).agg(
        *aggregations
    )

    metric_structs = [

        F.struct(
            F.lit(name).alias("metric"),
            F.col(name)
             .cast("decimal(28, 4)")
             .alias("value"),
            F.lit(kind).alias("metric_type"),
            F.lit(unit).alias("unit")
        )

        for name, (_, kind, unit)
        in definitions.items()
    ]

    return (
        aggregated
        .withColumn(
            "_metric",
            F.explode(F.array(*metric_structs))
        )
        .select(
            "month",
            "currency",
            "segment_key",
            F.lit(segment_type).alias("segment_type"),
            "_metric.*"
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 54.8 – Implement monthly policy growth
# MAGIC
# MAGIC
# MAGIC Cell 6 – Policy fact aggregation

# COMMAND ----------

def build_policy_kpis():

    policy_df = spark.table(POLICY_TABLE)

    require_columns(
        policy_df,
        [
            "policy_id",
            "start_date_sk",
            "annual_premium",
            "customer_sk"
        ],
        POLICY_TABLE
    )

    validate_grain(
        policy_df,
        ["policy_id"],
        POLICY_TABLE
    )

    policy_df = normalize_currency(policy_df)

    policy_df = attach_month(
        policy_df,
        "start_date_sk"
    )

    count_definitions = {

        "new_policies": (
            F.count("*"),
            "FLOW",
            "COUNT"
        ),

        "missing_policy_currency": (
            F.sum(
                F.when(~valid_currency(), 1)
                 .otherwise(0)
            ),
            "FLOW",
            "COUNT"
        )
    }

    financial_definitions = {

        "annualized_new_premium": (
            strict_sum("annual_premium"),
            "FLOW",
            "AMOUNT"
        )
    }

    policy_counts = aggregate_kpis(
        policy_df,
        count_definitions
    )

    policy_amounts = aggregate_kpis(
        policy_df,
        financial_definitions,
        monetary=True
    )

    return (
        policy_df,
        policy_counts.unionByName(policy_amounts)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 54.9 – Implement monthly premium payment KPIs
# MAGIC
# MAGIC
# MAGIC Cell 7 – Premium payment aggregation

# COMMAND ----------

def build_payment_kpis():

    payment_df = spark.table(PAYMENT_TABLE)

    require_columns(
        payment_df,
        [
            "payment_id",
            "payment_date_sk",
            "payment_amount"
        ],
        PAYMENT_TABLE
    )

    validate_grain(
        payment_df,
        ["payment_id"],
        PAYMENT_TABLE
    )

    payment_df = normalize_currency(payment_df)

    payment_df = attach_month(
        payment_df,
        "payment_date_sk"
    )

    if "payment_status" not in payment_df.columns:

        payment_df = payment_df.withColumn(
            "payment_status",
            F.lit("UNKNOWN")
        )

    payment_df = payment_df.withColumn(
        "_status",
        F.upper(
            F.trim(
                F.coalesce(
                    F.col("payment_status"),
                    F.lit("UNKNOWN")
                )
            )
        )
    )

    known_status = F.col("_status").isin(
        "SUCCESS",
        "SUCCESSFUL",
        "FAILED",
        "PENDING",
        "REFUNDED"
    )

    successful = F.col("_status").isin(
        "SUCCESS",
        "SUCCESSFUL"
    )

    amount = F.expr(
        "try_cast(payment_amount as decimal(28,4))"
    )

    unknown_status_count = F.sum(
        F.when(~known_status, 1).otherwise(0)
    )

    confirmed_collection = F.when(

        (unknown_status_count == 0)
        & (
            F.count(
                F.when(successful, amount)
            )
            ==
            F.sum(
                F.when(successful, 1).otherwise(0)
            )
        ),

        F.sum(
            F.when(successful, amount)
             .otherwise(F.lit(0))
        )
    )

    count_definitions = {

        "payment_transactions": (
            F.count("*"),
            "FLOW",
            "COUNT"
        ),

        "unknown_payment_status_count": (
            unknown_status_count,
            "FLOW",
            "COUNT"
        ),

        "missing_payment_currency": (
            F.sum(
                F.when(~valid_currency(), 1)
                 .otherwise(0)
            ),
            "FLOW",
            "COUNT"
        )
    }

    financial_definitions = {

        "recorded_payment_amount": (
            strict_sum("payment_amount"),
            "FLOW",
            "AMOUNT"
        ),

        "confirmed_successful_payment_amount": (
            confirmed_collection,
            "FLOW",
            "AMOUNT"
        )
    }

    return aggregate_kpis(
        payment_df,
        count_definitions
    ).unionByName(

        aggregate_kpis(
            payment_df,
            financial_definitions,
            monetary=True
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 54.10 – Implement monthly claims KPIs
# MAGIC
# MAGIC
# MAGIC Cell 8 – Claims aggregation

# COMMAND ----------

def build_claim_kpis():

    claim_df = spark.table(CLAIM_TABLE)

    require_columns(
        claim_df,
        [
            "claim_id",
            "claim_date_sk",
            "claim_amount",
            "claim_status"
        ],
        CLAIM_TABLE
    )

    validate_grain(
        claim_df,
        ["claim_id"],
        CLAIM_TABLE
    )

    claim_df = normalize_currency(claim_df)

    claim_df = attach_month(
        claim_df,
        "claim_date_sk"
    )

    status = F.upper(
        F.trim(
            F.coalesce(
                F.col("claim_status"),
                F.lit("UNKNOWN")
            )
        )
    )

    count_definitions = {

        "claims_submitted": (
            F.count("*"),
            "FLOW",
            "COUNT"
        ),

        "claims_currently_rejected": (
            F.sum(
                F.when(status == "REJECTED", 1)
                 .otherwise(0)
            ),
            "FLOW",
            "COUNT"
        ),

        "claims_currently_pending": (
            F.sum(
                F.when(status == "PENDING", 1)
                 .otherwise(0)
            ),
            "FLOW",
            "COUNT"
        ),

        "missing_claim_currency": (
            F.sum(
                F.when(~valid_currency(), 1)
                 .otherwise(0)
            ),
            "FLOW",
            "COUNT"
        )
    }

    financial_definitions = {

        "claim_requested_amount": (
            strict_sum("claim_amount"),
            "FLOW",
            "AMOUNT"
        )
    }

    result = aggregate_kpis(
        claim_df,
        count_definitions
    ).unionByName(

        aggregate_kpis(
            claim_df,
            financial_definitions,
            monetary=True
        )
    )

    return result

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 9 – Optional settlement aggregation

# COMMAND ----------

def build_settlement_kpis():

    df = spark.table(CLAIM_TABLE)

    required = [
        "settlement_date_sk",
        "settled_amount"
    ]

    if not all(c in df.columns for c in required):

        print(
            "Settlement data unavailable"
        )

        return None

    df = df.filter(
        F.col("settlement_date_sk").isNotNull()
        & (F.col("settlement_date_sk") > 0)
    )

    df = normalize_currency(df)

    df = attach_month(
        df,
        "settlement_date_sk"
    )

    return aggregate_kpis(

        df,

        {
            "settled_claim_amount": (
                strict_sum("settled_amount"),
                "FLOW",
                "AMOUNT"
            )
        },

        monetary=True
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 10 – Campaign analytics aggregation

# COMMAND ----------

def build_campaign_kpis():

    table = f"{GOLD}.monthly_campaign_conversion"

    if not spark.catalog.tableExists(table):

        print("Campaign monthly table unavailable")

        return None

    df = spark.table(table)

    required = [
        "campaign_id",
        "conversion_month",
        "converted_customers"
    ]

    missing = [
        c for c in required
        if c not in df.columns
    ]

    if missing:

        print("Campaign mapping required:", missing)

        df.printSchema()

        return None

    if "reporting_date" in df.columns:

        latest_reporting_date = (
            df.agg(F.max("reporting_date"))
              .first()[0]
        )

        df = df.filter(
            F.col("reporting_date")
            == F.lit(latest_reporting_date)
        )

    df = df.withColumn(
        "month",
        F.expr("""
            try_cast(
                concat(
                    substr(
                        cast(conversion_month as string),
                        1,
                        7
                    ),
                    '-01'
                )
                as date
            )
        """)
    )

    validate_grain(
        df,
        ["campaign_id", "month"],
        table
    )

    df = df.filter(
        F.col("month").between(
            F.lit(REPORT_START).cast("date"),
            F.lit(REPORT_END).cast("date")
        )
    )

    return aggregate_kpis(

        df,

        {
            "campaign_conversions": (
                strict_sum("converted_customers"),
                "FLOW",
                "COUNT"
            )
        }
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 54.12 – Implement month-end outstanding premium and collection rates
# MAGIC
# MAGIC Cell 11 – Premium due cohort

# COMMAND ----------

def build_due_cohort_kpis():

    table = f"{GOLD}.premium_outstanding"

    if not spark.catalog.tableExists(table):

        return None

    df = spark.table(table)

    required = [
        "schedule_id",
        "due_date",
        "reporting_date",
        "currency",
        "due_premium",
        "due_applied_collection",
        "collection_is_verified"
    ]

    if not all(c in df.columns for c in required):

        print("Outstanding KPI mapping required")

        df.printSchema()

        return None

    df = df.withColumn(
        "reporting_date",
        F.col("reporting_date").cast("date")
    ).withColumn(
        "due_date",
        F.col("due_date").cast("date")
    )

    df = df.filter(

        (
            F.col("reporting_date")
            == F.last_day("reporting_date")
        )

        &

        (
            F.trunc("due_date", "month")
            ==
            F.trunc("reporting_date", "month")
        )
    )

    validate_grain(
        df,
        ["schedule_id", "reporting_date"],
        table
    )

    df = df.withColumn(
        "month",
        F.trunc("reporting_date", "month")
    ).filter(
        F.col("month").between(
            F.lit(REPORT_START).cast("date"),
            F.lit(REPORT_END).cast("date")
        )
    )

    unverified = F.sum(

        F.when(

            ~F.coalesce(
                F.col("collection_is_verified")
                 .cast("boolean"),
                F.lit(False)
            ),

            1

        ).otherwise(0)
    )

    invalid_amounts = df.filter(

        (F.col("due_premium") < 0)

        | (F.col("due_applied_collection") < 0)

        | (
            F.col("due_applied_collection")
            > F.col("due_premium")
        )
    )

    if invalid_amounts.limit(1).count():

        raise RuntimeError(
            "Invalid due cohort amounts"
        )

    due_amount = strict_sum("due_premium")

    verified_collection = F.when(

        unverified == 0,

        strict_sum("due_applied_collection")
    )

    return aggregate_kpis(

        df,

        {
            "monthly_due_premium": (
                due_amount,
                "FLOW",
                "AMOUNT"
            ),

            "due_cohort_collection": (
                verified_collection,
                "FLOW",
                "AMOUNT"
            ),

            "due_cohort_outstanding": (
                due_amount - verified_collection,
                "STOCK",
                "AMOUNT"
            )
        },

        monetary=True
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 54.13 – Implement monthly active, lapsed and at-risk policy KPIs
# MAGIC
# MAGIC Cell 12 – Policy month-end snapshot

# COMMAND ----------

def build_month_end_policy_kpis():

    table = f"{MART}.fact_policy_lapse_risk_snapshot"

    if not spark.catalog.tableExists(table):

        return None

    df = spark.table(table)

    require_columns(

        df,

        [
            "policy_id",
            "reporting_date",
            "business_policy_status"
        ],

        table
    )

    df = df.withColumn(
        "reporting_date",
        F.col("reporting_date").cast("date")
    )

    df = df.filter(

        F.col("reporting_date")
        == F.last_day("reporting_date")
    )

    validate_grain(
        df,
        ["policy_id", "reporting_date"],
        table
    )

    df = df.withColumn(
        "month",
        F.trunc("reporting_date", "month")
    ).filter(
        F.col("month").between(
            F.lit(REPORT_START).cast("date"),
            F.lit(REPORT_END).cast("date")
        )
    )

    status = F.upper(
        F.trim(F.col("business_policy_status"))
    )

    definitions = {

        "month_end_active_policies": (
            F.sum(
                F.when(status == "ACTIVE", 1)
                 .otherwise(0)
            ),
            "STOCK",
            "COUNT"
        ),

        "month_end_lapsed_policies": (
            F.sum(
                F.when(status == "LAPSED", 1)
                 .otherwise(0)
            ),
            "STOCK",
            "COUNT"
        )
    }

    if all(c in df.columns for c in [
        "is_at_risk",
        "is_risk_assessed"
    ]):

        active = status == "ACTIVE"

        unassessed = F.sum(

            F.when(

                active

                & (

                    ~F.coalesce(
                        F.col("is_risk_assessed")
                         .cast("boolean"),
                        F.lit(False)
                    )

                    | F.col("is_at_risk").isNull()
                ),

                1

            ).otherwise(0)
        )

        definitions["month_end_at_risk_policies"] = (

            F.when(

                unassessed == 0,

                F.sum(

                    F.when(
                        active
                        & F.col("is_at_risk")
                           .cast("boolean"),
                        1
                    ).otherwise(0)
                )
            ),

            "STOCK",
            "COUNT"
        )

    return aggregate_kpis(
        df,
        definitions
    )

# COMMAND ----------

# MAGIC %md
# MAGIC > 54.14 – Region, product and agent-wise business growth
# MAGIC
# MAGIC Cell 13 – Reusable dimension enrichment

# COMMAND ----------

def build_segment_kpis(policy_df):

    configurations = [

        {
            "table": f"{MART}.dim_customer",
            "key": "customer_sk",
            "attribute": "region",
            "segment": "REGION"
        },

        {
            "table": f"{MART}.dim_product",
            "key": "product_sk",
            "attribute": "product_id",
            "segment": "PRODUCT"
        },

        {
            "table": f"{MART}.dim_agent",
            "key": "agent_sk",
            "attribute": "agent_id",
            "segment": "AGENT"
        }
    ]

    results = []

    for config in configurations:

        dim_df = spark.table(
            config["table"]
        )

        key = config["key"]
        attribute = config["attribute"]
        segment = config["segment"]

        require_columns(
            policy_df,
            [key],
            POLICY_TABLE
        )

        require_columns(
            dim_df,
            [key, attribute],
            config["table"]
        )

        validate_grain(
            dim_df,
            [key],
            config["table"]
        )

        lookup_df = dim_df.select(
            key,
            F.col(attribute)
             .cast("string")
             .alias("_segment_value")
        )

        enriched = policy_df.join(
            lookup_df,
            key,
            "left"
        )

        enriched = enriched.withColumn(
            "segment_key",
            F.coalesce(
                F.col("_segment_value"),
                F.lit("UNKNOWN")
            )
        )

        count_result = aggregate_kpis(

            enriched,

            {
                "new_policies": (
                    F.count("*"),
                    "FLOW",
                    "COUNT"
                )
            },

            segment_type=segment
        )

        money_result = aggregate_kpis(

            enriched,

            {
                "annualized_new_premium": (
                    strict_sum("annual_premium"),
                    "FLOW",
                    "AMOUNT"
                )
            },

            monetary=True,

            segment_type=segment
        )

        results.extend(
            [count_result, money_result]
        )

    return results

# COMMAND ----------

# MAGIC %md
# MAGIC 54.15 – Small correction before executing the pipeline
# MAGIC
# MAGIC Replace the monetary/nonmonetary logic with:

# COMMAND ----------

def aggregate_kpis(
    df,
    definitions,
    monetary=False,
    segment_type="ALL"
):

    if "segment_key" not in df.columns:

        df = df.withColumn(
            "segment_key",
            F.lit("ALL")
        )

    if monetary:

        df = normalize_currency(df).filter(
            valid_currency()
        ).withColumn(
            "_report_currency",
            F.col("currency")
        )

    else:

        df = df.withColumn(
            "_report_currency",
            F.lit("ALL")
        )

    keys = [
        "month",
        "_report_currency",
        "segment_key"
    ]

    aggregations = [
        expression.alias(name)
        for name, (expression, kind, unit)
        in definitions.items()
    ]

    aggregated = df.groupBy(*keys).agg(
        *aggregations
    )

    metric_structs = [

        F.struct(
            F.lit(name).alias("metric"),
            F.col(name)
             .cast("decimal(28, 4)")
             .alias("value"),
            F.lit(kind).alias("metric_type"),
            F.lit(unit).alias("unit")
        )

        for name, (_, kind, unit)
        in definitions.items()
    ]

    return (
        aggregated
        .withColumn(
            "_metric",
            F.explode(F.array(*metric_structs))
        )
        .select(
            "month",
            F.col("_report_currency").alias("currency"),
            "segment_key",
            F.lit(segment_type).alias("segment_type"),
            "_metric.*"
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Replace keys with:

# COMMAND ----------

keys = [
    "month",
    "_report_currency",
    "segment_key"
]

# COMMAND ----------

F.col("_report_currency").alias("currency")

# COMMAND ----------

# MAGIC %md
# MAGIC 54.16 – Implement a calendar spine and combine monthly KPIs
# MAGIC
# MAGIC
# MAGIC Cell 14 – Build the reporting calendar

# COMMAND ----------

def build_calendar():

    return spark.sql(f"""

        SELECT explode(

            sequence(

                CAST('{REPORT_START}' AS DATE),

                CAST('{REPORT_END}' AS DATE),

                INTERVAL 1 MONTH

            )

        ) AS month

    """)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 15 – Metric registry

# COMMAND ----------

METRIC_REGISTRY = [

    ("new_policies", "FLOW", "COUNT"),

    ("new_customers", "NON_ADDITIVE", "COUNT"),

    ("annualized_new_premium", "FLOW", "AMOUNT"),

    ("payment_transactions", "FLOW", "COUNT"),

    ("unknown_payment_status_count", "FLOW", "COUNT"),

    ("recorded_payment_amount", "FLOW", "AMOUNT"),

    ("confirmed_successful_payment_amount", "FLOW", "AMOUNT"),

    ("claims_submitted", "FLOW", "COUNT"),

    ("claims_currently_rejected", "FLOW", "COUNT"),

    ("claims_currently_pending", "FLOW", "COUNT"),

    ("claim_requested_amount", "FLOW", "AMOUNT"),

    ("settled_claim_amount", "FLOW", "AMOUNT"),

    ("campaign_conversions", "FLOW", "COUNT"),

    ("campaign_target_customers", "FLOW", "COUNT"),

    ("monthly_due_premium", "FLOW", "AMOUNT"),

    ("due_cohort_collection", "FLOW", "AMOUNT"),

    ("due_cohort_outstanding", "STOCK", "AMOUNT"),

    ("month_end_active_policies", "STOCK", "COUNT"),

    ("month_end_lapsed_policies", "STOCK", "COUNT"),

    ("month_end_at_risk_policies", "STOCK", "COUNT"),

    ("missing_policy_currency", "FLOW", "COUNT"),

    ("missing_payment_currency", "FLOW", "COUNT"),

    ("missing_claim_currency", "FLOW", "COUNT")
]

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 16 – Dynamic KPI pipeline

# COMMAND ----------

SERIES_KEYS = [
    "metric",
    "metric_type",
    "unit",
    "currency",
    "segment_type",
    "segment_key"
]

def build_monthly_business_kpis():

    policy_df, policy_kpis = build_policy_kpis()

    frames = [

        policy_kpis,

        build_payment_kpis(),

        build_claim_kpis(),

        build_settlement_kpis(),

        build_campaign_kpis(),

        build_due_cohort_kpis(),

        build_month_end_policy_kpis()
    ]

    frames.extend(
        build_segment_kpis(policy_df)
    )

    frames = [
        df for df in frames
        if df is not None
    ]

    observed = reduce(

        lambda left, right:
            left.unionByName(right),

        frames
    )

    series_rows = []

    for metric, kind, unit in METRIC_REGISTRY:

        currencies = (

            REPORT_CURRENCIES

            if unit == "AMOUNT"

            else ["ALL"]
        )

        for currency in currencies:

            series_rows.append(
                (
                    metric,
                    kind,
                    unit,
                    currency,
                    "ALL",
                    "ALL"
                )
            )

    expected_series = spark.createDataFrame(
        series_rows,
        SERIES_KEYS
    )

    available_series = observed.select(
        *SERIES_KEYS
    )

    all_series = expected_series.unionByName(
        available_series
    ).distinct()

    calendar = build_calendar()

    monthly_grid = calendar.crossJoin(
        all_series
    )

    result = monthly_grid.join(

        observed,

        ["month"] + SERIES_KEYS,

        "left"
    )

    return result.withColumn(

        "availability",

        F.when(
            F.col("value").isNull(),
            F.lit("UNAVAILABLE")
        ).otherwise(
            F.lit("OBSERVED")
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 54.17 – Calculate business ratios
# MAGIC
# MAGIC
# MAGIC Cell 17 – Reusable percentage calculation

# COMMAND ----------

def calculate_ratio(
    df,
    numerator_metric,
    denominator_metric,
    output_metric
):

    keys = [
        "month",
        "currency",
        "segment_type",
        "segment_key"
    ]

    numerator = (

        df.filter(

            (F.col("metric") == numerator_metric)

            & (F.col("segment_type") == "ALL")
        )

        .select(
            *keys,

            F.col("value").alias("numerator")
        )
    )

    denominator = (

        df.filter(

            (F.col("metric") == denominator_metric)

            & (F.col("segment_type") == "ALL")
        )

        .select(
            *keys,

            F.col("value").alias("denominator")
        )
    )

    return (

        numerator.join(
            denominator,
            keys,
            "inner"
        )

        .withColumn(

            "value",

            F.when(

                F.col("denominator") > 0,

                (
                    F.col("numerator")
                    / F.col("denominator")
                ) * 100
            ).cast("decimal(28,4)")
        )

        .withColumn(
            "metric",
            F.lit(output_metric)
        )

        .withColumn(
            "metric_type",
            F.lit("RATIO")
        )

        .withColumn(
            "unit",
            F.lit("PERCENT")
        )

        .withColumn(

            "availability",

            F.when(
                F.col("value").isNull(),
                "UNAVAILABLE"
            ).otherwise("OBSERVED")
        )

        .drop("numerator", "denominator")
    )

def add_business_ratios(df):

    ratios = [

        (
            "due_cohort_collection",
            "monthly_due_premium",
            "premium_collection_rate"
        ),

        (
            "campaign_conversions",
            "campaign_target_customers",
            "campaign_conversion_rate"
        ),

        (
            "month_end_at_risk_policies",
            "month_end_active_policies",
            "policy_lapse_risk_rate"
        )
    ]

    results = [df]

    for numerator, denominator, metric in ratios:

        results.append(

            calculate_ratio(
                df,
                numerator,
                denominator,
                metric
            )
        )

    return reduce(

        lambda left, right:
            left.unionByName(right),

        results
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 54.18 – Audit logging, validation and production-level publication
# MAGIC
# MAGIC Cell 18 – Create audit table

# COMMAND ----------

spark.sql(f"""

    CREATE TABLE IF NOT EXISTS {AUDIT_TABLE}

    (
        run_id STRING,
        step_number INT,
        status STRING,
        row_count BIGINT,
        message STRING,
        event_timestamp TIMESTAMP
    )

    USING DELTA

""")

# COMMAND ----------

def write_growth_audit(
    status,
    row_count=0,
    message=""
):

    audit_df = spark.createDataFrame(

        [
            (
                RUN_ID,
                54,
                status,
                int(row_count),
                str(message)[:4000]
            )
        ],

        """
            run_id STRING,
            step_number INT,
            status STRING,
            row_count LONG,
            message STRING
        """
    )

    (
        audit_df
        .withColumn(
            "event_timestamp",
            F.current_timestamp()
        )
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(AUDIT_TABLE)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 19 – Final KPI validation

# COMMAND ----------

KPI_GRAIN = [
    "month",
    "metric",
    "currency",
    "segment_type",
    "segment_key"
]

def validate_business_kpis(df):

    validate_grain(
        df,
        KPI_GRAIN,
        "Monthly Business KPIs"
    )

    invalid_rates = df.filter(

        (F.col("metric_type") == "RATIO")

        & (

            (F.col("value") < 0)

            | (F.col("value") > 100)
        )
    )

    if invalid_rates.limit(1).count():

        display(invalid_rates)

        raise RuntimeError(
            "Invalid business KPI percentages"
        )

    inconsistent_availability = df.filter(

        (
            (F.col("availability") == "OBSERVED")

            & F.col("value").isNull()
        )

        |

        (
            (F.col("availability") == "UNAVAILABLE")

            & F.col("value").isNotNull()
        )
    )

    if inconsistent_availability.limit(1).count():

        raise RuntimeError(
            "Inconsistent KPI availability"
        )

    observed_policies = df.filter(

        (F.col("metric") == "new_policies")

        & (F.col("segment_type") == "ALL")

        & F.col("value").isNotNull()
    )

    if not observed_policies.limit(1).count():

        raise RuntimeError(
            "No observed policy data in reporting period"
        )

    print("Business KPI validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 20 – Historical data protection

# COMMAND ----------

PREDICATE = f"""

    month >= DATE '{REPORT_START}'

    AND

    month <= DATE '{REPORT_END}'

"""

def protect_existing_kpis(new_df):

    if not spark.catalog.tableExists(
        TARGET_TABLE
    ):

        return

    existing_df = spark.table(
        TARGET_TABLE
    ).filter(
        F.expr(PREDICATE)
    )

    validate_grain(
        existing_df,
        KPI_GRAIN,
        TARGET_TABLE
    )

    previously_available = (

        existing_df.filter(
            F.col("value").isNotNull()
        )

        .select(
            *KPI_GRAIN,

            F.col("value")
             .alias("previous_published_value")
        )
    )

    new_values = new_df.select(
        *KPI_GRAIN,

        F.col("value").alias("new_value")
    )

    lost_metrics = previously_available.join(

        new_values,

        KPI_GRAIN,

        "left"

    ).filter(
        F.col("new_value").isNull()
    )

    if lost_metrics.limit(1).count():

        display(lost_metrics)

        raise RuntimeError(

            "Previously available KPI data would be lost. "
            "Publication blocked."
        )

# COMMAND ----------

# MAGIC %md
# MAGIC 54.19 – Execute the complete Step 54 pipeline
# MAGIC
# MAGIC
# MAGIC Cell 21 – Main pipeline orchestration

# COMMAND ----------

STAGING_TABLE = f"{OPS}.business_kpi_stage"

RUN_ID = str(uuid4())

row_count = 0

write_growth_audit(
    "STARTED",
    message="Step 54 pipeline started"
)

try:

    print("1. Building monthly business KPIs")

    monthly_df = build_monthly_business_kpis()

    print("2. Calculating business ratios")

    final_df = add_business_ratios(monthly_df)

    print("3. Preparing staging data")

    final_df = (

        final_df
        .withColumn("_run_id", F.lit(RUN_ID))
        .withColumn(
            "_processed_at",
            F.current_timestamp()
        )
    )

    (
        final_df.write

        .format("delta")

        .mode("append")

        .saveAsTable(STAGING_TABLE)
    )

    stage_df = spark.table(
        STAGING_TABLE
    ).filter(
        F.col("_run_id") == RUN_ID
    )

    print("4. Validating staged data")

    validate_business_kpis(stage_df)

    row_count = stage_df.count()

    if row_count == 0:

        raise RuntimeError(
            "Empty KPI publication blocked"
        )

    print("5. Protecting published history")

    protect_existing_kpis(stage_df)

    print("6. Publishing validated KPIs")

    if spark.catalog.tableExists(
        TARGET_TABLE
    ):

        (
            stage_df.write

            .format("delta")

            .mode("overwrite")

            .option(
                "replaceWhere",
                PREDICATE
            )

            .saveAsTable(TARGET_TABLE)
        )

    else:

        (
            stage_df.write

            .format("delta")

            .mode("append")

            .saveAsTable(TARGET_TABLE)
        )

    write_growth_audit(

        "SUCCESS",

        row_count,

        "Step 54 publication completed"
    )

    print("Step 54 KPI publication SUCCESS")

    print("Published rows:", row_count)

except Exception as error:

    write_growth_audit(

        "FAILED",

        row_count,

        str(error)
    )

    print("Step 54 pipeline FAILED")

    raise

# COMMAND ----------

# MAGIC %md
# MAGIC Expected successful execution
# MAGIC
# MAGIC 1. Building monthly business KPIs
# MAGIC
# MAGIC 2. Calculating business ratios
# MAGIC
# MAGIC 3. Preparing staging data
# MAGIC
# MAGIC 4. Validating staged data
# MAGIC
# MAGIC Business KPI validation successful
# MAGIC
# MAGIC 5. Protecting published history
# MAGIC
# MAGIC 6. Publishing validated KPIs
# MAGIC
# MAGIC Step 54 KPI publication SUCCESS
# MAGIC
# MAGIC Published rows: <actual row count>

# COMMAND ----------

# MAGIC %md
# MAGIC 54.20 – Implement MoM, YoY and rolling business growth

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 22 – Monthly growth view

# COMMAND ----------

spark.sql(f"""

CREATE OR REPLACE VIEW {GOLD}.monthly_business_growth AS

WITH base AS (

    SELECT

        *,

        YEAR(month) * 12
        + MONTH(month) AS month_index

    FROM {TARGET_TABLE}

),

previous_values AS (

    SELECT

        *,

        LAG(value, 1) OVER (

            PARTITION BY
                metric,
                currency,
                segment_type,
                segment_key

            ORDER BY month

        ) AS last_value,

        LAG(month, 1) OVER (

            PARTITION BY
                metric,
                currency,
                segment_type,
                segment_key

            ORDER BY month

        ) AS last_month,

        LAG(value, 12) OVER (

            PARTITION BY
                metric,
                currency,
                segment_type,
                segment_key

            ORDER BY month

        ) AS last_year_value,

        LAG(month, 12) OVER (

            PARTITION BY
                metric,
                currency,
                segment_type,
                segment_key

            ORDER BY month

        ) AS last_year_month

    FROM base

),

rolling_values AS (

    SELECT

        *,

        COUNT(value) OVER (

            PARTITION BY
                metric,
                currency,
                segment_type,
                segment_key

            ORDER BY month_index

            RANGE BETWEEN 2 PRECEDING
            AND CURRENT ROW

        ) AS observed_3m,

        AVG(value) OVER (

            PARTITION BY
                metric,
                currency,
                segment_type,
                segment_key

            ORDER BY month_index

            RANGE BETWEEN 2 PRECEDING
            AND CURRENT ROW

        ) AS avg_3m,

        COUNT(value) OVER (

            PARTITION BY
                metric,
                currency,
                segment_type,
                segment_key

            ORDER BY month_index

            RANGE BETWEEN 11 PRECEDING
            AND CURRENT ROW

        ) AS observed_12m,

        AVG(value) OVER (

            PARTITION BY
                metric,
                currency,
                segment_type,
                segment_key

            ORDER BY month_index

            RANGE BETWEEN 11 PRECEDING
            AND CURRENT ROW

        ) AS avg_12m

    FROM previous_values

)

SELECT

    *,

    CASE

        WHEN last_month = ADD_MONTHS(month, -1)

        THEN last_value

    END AS previous_month_value,

    CASE

        WHEN last_month = ADD_MONTHS(month, -1)

        AND last_value > 0

        AND metric_type <> 'RATIO'

        THEN ROUND(
            (value - last_value)
            / last_value * 100,
            2
        )

    END AS mom_growth_pct,

    CASE

        WHEN last_year_month = ADD_MONTHS(month, -12)

        AND last_year_value > 0

        AND metric_type <> 'RATIO'

        THEN ROUND(
            (value - last_year_value)
            / last_year_value * 100,
            2
        )

    END AS yoy_growth_pct,

    CASE

        WHEN metric_type = 'RATIO'

        AND last_month = ADD_MONTHS(month, -1)

        THEN ROUND(value - last_value, 2)

    END AS mom_change_percentage_points,

    CASE

        WHEN observed_3m = 3

        AND metric_type = 'FLOW'

        THEN ROUND(avg_3m, 2)

    END AS rolling_3_month_avg,

    CASE

        WHEN observed_12m = 12

        AND metric_type = 'FLOW'

        THEN ROUND(avg_12m, 2)

    END AS rolling_12_month_avg

FROM rolling_values

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify monthly policy growth

# COMMAND ----------

display(

    spark.table(
        f"{GOLD}.monthly_business_growth"
    )

    .filter(

        (F.col("metric") == "new_policies")

        & (F.col("segment_type") == "ALL")
    )

    .select(

        "month",

        "value",

        "previous_month_value",

        "mom_growth_pct",

        "yoy_growth_pct",

        "rolling_3_month_avg",

        "availability"
    )

    .orderBy("month")
)

# COMMAND ----------

# MAGIC %md
# MAGIC 54.21 – Quarterly and yearly business growth
# MAGIC
# MAGIC Cell 23 – Reusable quarterly/yearly growth view creation

# COMMAND ----------

def create_period_growth_view(

    view_name,

    period,

    expected_months
):

    spark.sql(f"""

        CREATE OR REPLACE VIEW {GOLD}.{view_name} AS

        WITH aggregated AS (

            SELECT

                CAST(
                    DATE_TRUNC('{period}', month)
                    AS DATE
                ) AS period_start,

                metric,

                currency,

                segment_type,

                segment_key,

                COUNT(value) AS observed_months,

                CASE

                    WHEN COUNT(value) = {expected_months}

                    THEN SUM(value)

                END AS period_value

            FROM {TARGET_TABLE}

            WHERE metric_type = 'FLOW'

            GROUP BY

                CAST(
                    DATE_TRUNC('{period}', month)
                    AS DATE
                ),

                metric,

                currency,

                segment_type,

                segment_key

        ),

        comparison AS (

            SELECT

                *,

                LAG(period_value) OVER (

                    PARTITION BY

                        metric,
                        currency,
                        segment_type,
                        segment_key

                    ORDER BY period_start

                ) AS previous_period_value,

                LAG(period_start) OVER (

                    PARTITION BY

                        metric,
                        currency,
                        segment_type,
                        segment_key

                    ORDER BY period_start

                ) AS previous_period_start

            FROM aggregated

        )

        SELECT

            *,

            CASE

                WHEN previous_period_start
                    = ADD_MONTHS(
                        period_start,
                        -{expected_months}
                    )

                AND previous_period_value > 0

                THEN ROUND(

                    (
                        period_value
                        - previous_period_value
                    )

                    / previous_period_value

                    * 100,

                    2
                )

            END AS growth_pct

        FROM comparison

    """)

create_period_growth_view(

    "quarterly_business_growth",

    "QUARTER",

    3
)

create_period_growth_view(

    "yearly_business_growth",

    "YEAR",

    12
)

# COMMAND ----------

# MAGIC %md
# MAGIC 54.22 – Year-to-date business KPIs
# MAGIC
# MAGIC Cell 24 – YTD calculation

# COMMAND ----------

spark.sql(f"""

CREATE OR REPLACE VIEW {GOLD}.business_ytd_kpis AS

WITH ytd AS (

    SELECT

        month,

        metric,

        currency,

        segment_type,

        segment_key,

        value,

        SUM(value) OVER (

            PARTITION BY

                YEAR(month),

                metric,

                currency,

                segment_type,

                segment_key

            ORDER BY month

            ROWS BETWEEN UNBOUNDED PRECEDING
            AND CURRENT ROW

        ) AS observed_ytd_value,

        COUNT(value) OVER (

            PARTITION BY

                YEAR(month),

                metric,

                currency,

                segment_type,

                segment_key

            ORDER BY month

            ROWS BETWEEN UNBOUNDED PRECEDING
            AND CURRENT ROW

        ) AS observed_months

    FROM {TARGET_TABLE}

    WHERE metric_type = 'FLOW'

)

SELECT

    *,

    CASE

        WHEN observed_months = MONTH(month)

        THEN observed_ytd_value

    END AS complete_ytd_value

FROM ytd

""")

# COMMAND ----------

# MAGIC %md
# MAGIC 54.23 – Business target achievement
# MAGIC
# MAGIC Cell 25 – Target configuration table

# COMMAND ----------

spark.sql(f"""

CREATE TABLE IF NOT EXISTS

    {OPS}.monthly_business_targets

(
    month DATE,

    metric STRING,

    currency STRING,

    segment_type STRING,

    segment_key STRING,

    target_value DECIMAL(28,4)
)

USING DELTA

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 26 – Target achievement view

# COMMAND ----------

target_config_df = spark.table(
    f"{OPS}.monthly_business_targets"
)

validate_grain(

    target_config_df,

    KPI_GRAIN,

    "Business targets"
)

# COMMAND ----------

spark.sql(f"""

CREATE OR REPLACE VIEW

    {GOLD}.business_target_achievement

AS

SELECT

    actual.month,

    actual.metric,

    actual.currency,

    actual.segment_type,

    actual.segment_key,

    actual.value AS actual_value,

    target.target_value,

    CASE

        WHEN target.target_value > 0

        THEN ROUND(

            actual.value
            / target.target_value
            * 100,

            2
        )

    END AS actual_to_target_pct

FROM {TARGET_TABLE} actual

LEFT JOIN {OPS}.monthly_business_targets target

    ON actual.month = target.month

    AND actual.metric = target.metric

    AND actual.currency = target.currency

    AND actual.segment_type = target.segment_type

    AND actual.segment_key = target.segment_key

""")

# COMMAND ----------

# MAGIC %md
# MAGIC 54.24 – Create department-level reporting views
# MAGIC
# MAGIC
# MAGIC Cell 27 – Reusable segment view creation

# COMMAND ----------

for segment, view_name in [

    ("REGION", "region_business_kpis"),

    ("PRODUCT", "product_business_kpis"),

    ("AGENT", "agent_business_kpis")

]:

    spark.sql(f"""

        CREATE OR REPLACE VIEW

            {GOLD}.{view_name}

        AS

        SELECT *

        FROM {GOLD}.monthly_business_growth

        WHERE segment_type = '{segment}'

    """)

# COMMAND ----------

# MAGIC %md
# MAGIC Create the data quality view.

# COMMAND ----------

spark.sql(f"""

CREATE OR REPLACE VIEW

    {GOLD}.business_kpi_data_quality

AS

SELECT

    month,

    metric,

    currency,

    segment_type,

    segment_key,

    availability,

    value,

    _run_id,

    _processed_at

FROM {TARGET_TABLE}

WHERE availability = 'UNAVAILABLE'

   OR metric IN (

       'missing_policy_currency',

       'missing_payment_currency',

       'missing_claim_currency',

       'unknown_payment_status_count'

   )

""")

# COMMAND ----------

# MAGIC %md
# MAGIC 54.27 – Final production validation
# MAGIC
# MAGIC
# MAGIC Validation 1 – Duplicate grain check

# COMMAND ----------

target_df = spark.table(TARGET_TABLE)

validate_grain(

    target_df,

    KPI_GRAIN,

    TARGET_TABLE
)

print("Duplicate grain validation passed")

# COMMAND ----------

# MAGIC %md
# MAGIC Validation 2 – Region-wise reconciliation

# COMMAND ----------

overall = (

    target_df

    .filter(

        (F.col("metric") == "new_policies")

        & (F.col("segment_type") == "ALL")

        & F.col("value").isNotNull()
    )

    .select(

        "month",

        F.col("value").alias("overall_count")
    )
)

regional = (

    target_df

    .filter(

        (F.col("metric") == "new_policies")

        & (F.col("segment_type") == "REGION")

        & F.col("value").isNotNull()
    )

    .groupBy("month")

    .agg(

        F.sum("value")
         .alias("regional_count")
    )
)

reconciliation = overall.join(

    regional,

    "month",

    "full"
)

display(reconciliation)

# COMMAND ----------

failed_reconciliation = reconciliation.filter(

    F.col("overall_count").isNull()

    | F.col("regional_count").isNull()

    | (

        F.col("overall_count")

        != F.col("regional_count")
    )
)

if failed_reconciliation.limit(1).count():

    raise RuntimeError(
        "Regional reconciliation failed"
    )

print("Regional reconciliation passed")

# COMMAND ----------

# MAGIC %md
# MAGIC Validation 3 – Data availability summary

# COMMAND ----------

display(

    target_df

    .filter(
        F.col("segment_type") == "ALL"
    )

    .groupBy("availability")

    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validation 4 – Pipeline audit

# COMMAND ----------

display(

    spark.table(AUDIT_TABLE)

    .orderBy(
        F.col("event_timestamp").desc()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validation 5 – Delta table history

# COMMAND ----------

display(

    spark.sql(

        f"DESCRIBE HISTORY {TARGET_TABLE}"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 54.28 – Production failure and recovery
# MAGIC
# MAGIC Recovery execution
# MAGIC
# MAGIC Suppose October 2026 data needs correction.
# MAGIC
# MAGIC Change the reporting configuration:

# COMMAND ----------

# REPORT_START = "2026-10-01"

# REPORT_END = "2026-10-01"

# COMMAND ----------

# MAGIC %md
# MAGIC Recalculate the predicate:

# COMMAND ----------

# PREDICATE = f"""

#     month >= DATE '{REPORT_START}'

#     AND

#     month <= DATE '{REPORT_END}'

# """

# COMMAND ----------

# MAGIC %md
# MAGIC Correct the upstream error and rerun Cell 21.
# MAGIC
# MAGIC
# MAGIC Because growth, YTD and rolling calculations are implemented as reporting views, they will 
# MAGIC
# MAGIC automatically calculate against the corrected October values when queried.
# MAGIC
# MAGIC Do not truncate the Gold table, staging history or audit table.
# MAGIC
# MAGIC In production, staging retention should later be managed through an approved retention policy.

# COMMAND ----------

