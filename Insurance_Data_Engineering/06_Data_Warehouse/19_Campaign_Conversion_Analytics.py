# Databricks notebook source
# MAGIC %md
# MAGIC Step 51.6 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.7 – Centralized configuration

# COMMAND ----------

catalog = "insurance_dev"

campaign_fact = f"{catalog}.mart.fact_campaign_customer"

activity_fact = f"{catalog}.mart.fact_telecaller_activity"

dim_campaign = f"{catalog}.mart.dim_campaign"
dim_customer = f"{catalog}.mart.dim_customer"
dim_date = f"{catalog}.mart.dim_date"

analysis_table = (
    f"{catalog}.gold.campaign_customer_analysis"
)

snapshot_table = (
    f"{catalog}.mart.fact_campaign_performance_snapshot"
)

audit_table = (
    f"{catalog}.operations.campaign_conversion_audit"
)

reporting_date = datetime.now(
    ZoneInfo("Asia/Singapore")
).date().isoformat()

run_id = str(uuid.uuid4())
start_time = datetime.now(timezone.utc)

minimum_coverage = 80.0
high_performance_rate = 70.0
medium_performance_rate = 40.0

rule_version = "PRACTICE_V1"

print("Reporting date:", reporting_date)
print("Run ID:", run_id)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 3 – Source dependency and schema validation
# MAGIC
# MAGIC Step 51.8 – Validate mandatory source tables

# COMMAND ----------

required_tables = [
    campaign_fact,
    dim_campaign,
    dim_customer,
    dim_date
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

activity_available = spark.catalog.tableExists(
    activity_fact
)

print("Mandatory source validation successful")
print("Telecaller fact available:", activity_available)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.9 – Read existing datasets

# COMMAND ----------

campaign_df = spark.table(campaign_fact)

campaign_dim_df = spark.table(dim_campaign)

customer_df = spark.table(dim_customer)

date_df = spark.table(dim_date)

activity_df = (
    spark.table(activity_fact)
    if activity_available
    else None
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.10 – Source profiling

# COMMAND ----------

source_datasets = {
    "Campaign Fact": campaign_df,
    "Campaign Dimension": campaign_dim_df,
    "Customer Dimension": customer_df,
    "Date Dimension": date_df
}

if activity_available:
    source_datasets["Telecaller Fact"] = activity_df

for name, df in source_datasets.items():

    print("\nDataset:", name)
    print("Record count:", df.count())

    df.printSchema()

# COMMAND ----------

display(campaign_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.11 – Reusable column validation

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
# MAGIC Step 51.12 – Validate mandatory columns

# COMMAND ----------

validate_columns(
    campaign_df,
    [
        "campaign_id",
        "customer_id",
        "campaign_sk",
        "customer_sk"
    ],
    "Campaign Fact"
)

validate_columns(
    campaign_dim_df,
    ["campaign_sk", "campaign_name"],
    "Campaign Dimension"
)

validate_columns(
    customer_df,
    ["customer_sk", "region"],
    "Customer Dimension"
)

validate_columns(
    date_df,
    ["date_sk", "full_date"],
    "Date Dimension"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.13 – Handle optional columns dynamically

# COMMAND ----------

def add_optional_columns(df, column_config):

    for column_name, data_type in column_config.items():

        if column_name not in df.columns:

            df = df.withColumn(
                column_name,
                F.lit(None).cast(data_type)
            )

            print("Unavailable:", column_name)

        else:

            print("Available:", column_name)

    return df

# COMMAND ----------

conversion_status_available = (
    "conversion_status" in campaign_df.columns
)

campaign_df = add_optional_columns(
    campaign_df,
    {
        "conversion_status": "string",
        "conversion_date_sk": "long",
        "source_updated_at": "timestamp"
    }
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 4 – Composite grain and duplicate validation
# MAGIC
# MAGIC
# MAGIC Step 51.14 – Standardize business keys

# COMMAND ----------

campaign_cleaned_df = (
    campaign_df

    .withColumn(
        "campaign_id",
        F.trim(F.col("campaign_id").cast("string"))
    )

    .withColumn(
        "customer_id",
        F.trim(F.col("customer_id").cast("string"))
    )

    .withColumn(
        "source_updated_at",
        F.expr(
            "try_cast(source_updated_at AS TIMESTAMP)"
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.15 – Create grain validation function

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
# MAGIC Step 51.16 – Detect duplicate campaign participation

# COMMAND ----------

duplicate_campaign_df = (
    campaign_cleaned_df

    .groupBy(
        "campaign_id",
        "customer_id"
    )

    .count()

    .filter("count > 1")
)

display(duplicate_campaign_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.17 – Validate final source grain

# COMMAND ----------

validate_grain(
    campaign_cleaned_df,
    ["campaign_id", "customer_id"],
    "Campaign Customer Fact"
)

source_count = campaign_cleaned_df.count()

if source_count == 0:
    raise RuntimeError("Campaign Fact is empty")

print("Source count:", source_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 5 – Conversion status transformation
# MAGIC
# MAGIC
# MAGIC Step 51.18 – Standardize conversion status

# COMMAND ----------

campaign_cleaned_df = (
    campaign_cleaned_df

    .withColumn(
        "raw_conversion_status",
        F.col("conversion_status")
    )

    .withColumn(
        "conversion_status",
        F.upper(
            F.trim("conversion_status")
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.19 – Normalize conversion outcomes

# COMMAND ----------

campaign_cleaned_df = (
    campaign_cleaned_df

    .withColumn(
        "conversion_status",

        F.when(
            F.col("conversion_status") == "CONVERTED",
            "CONVERTED"
        )

        .when(
            F.col("conversion_status") == "NOT_CONVERTED",
            "NOT_CONVERTED"
        )

        .when(
            F.col("conversion_status") == "PENDING",
            "PENDING"
        )

        .otherwise("UNKNOWN")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.20 – Generate conversion indicators

# COMMAND ----------

status_mapping = {
    "is_converted": "CONVERTED",
    "is_not_converted": "NOT_CONVERTED",
    "is_pending": "PENDING",
    "is_unknown": "UNKNOWN"
}

for column_name, status in status_mapping.items():

    campaign_cleaned_df = (
        campaign_cleaned_df

        .withColumn(
            column_name,

            F.when(
                F.col("conversion_status") == status,
                1
            ).otherwise(0)
        )
    )

campaign_cleaned_df = (
    campaign_cleaned_df

    .withColumn(
        "is_targeted",
        F.lit(1)
    )

    .withColumn(
        "is_known_final_outcome",

        F.col("is_converted")
        + F.col("is_not_converted")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.21 – Validate conversion indicators

# COMMAND ----------

invalid_status_df = (
    campaign_cleaned_df

    .filter(
        (
            F.col("is_converted")
            + F.col("is_not_converted")
            + F.col("is_pending")
            + F.col("is_unknown")
        ) != 1
    )
)

if invalid_status_df.count() > 0:

    raise RuntimeError(
        "Invalid conversion indicator classification"
    )

print("Conversion indicator validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.22 – Display conversion distribution

# COMMAND ----------

display(
    campaign_cleaned_df

    .groupBy("conversion_status")

    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 6 – Dimension enrichment
# MAGIC
# MAGIC
# MAGIC Step 51.23 – Prepare Campaign Dimension

# COMMAND ----------

campaign_lookup = (
    campaign_dim_df

    .select(
        "campaign_sk",
        "campaign_name"
    )
)

validate_grain(
    campaign_lookup,
    ["campaign_sk"],
    "Campaign Dimension"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.24 – Prepare Customer Dimension

# COMMAND ----------

customer_lookup = (
    customer_df

    .select(
        "customer_sk",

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
# MAGIC Step 51.25 – Prepare Date Dimension

# COMMAND ----------

date_lookup = (
    date_df

    .select(
        F.col("date_sk")
        .alias("conversion_date_sk"),

        F.expr("try_cast(full_date AS DATE)")
        .alias("conversion_date")
    )
)

validate_grain(
    date_lookup,
    ["conversion_date_sk"],
    "Conversion Date Dimension"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.26 – Join fact and dimensions

# COMMAND ----------

campaign_enriched_df = (
    campaign_cleaned_df

    .drop(
        "campaign_name",
        "customer_region",
        "conversion_date"
    )

    .join(
        campaign_lookup,
        "campaign_sk",
        "left"
    )

    .join(
        customer_lookup,
        "customer_sk",
        "left"
    )

    .join(
        date_lookup,
        "conversion_date_sk",
        "left"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.27 – Validate join count

# COMMAND ----------

after_join_count = campaign_enriched_df.count()

if source_count != after_join_count:

    raise RuntimeError(
        "Record count changed after dimension joins"
    )

print("Before join:", source_count)
print("After join:", after_join_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.28 – Generate dimension quality flags

# COMMAND ----------

campaign_enriched_df = (
    campaign_enriched_df

    .withColumn(
        "dimension_quality_status",

        F.when(
            F.col("campaign_name").isNull(),
            "CAMPAIGN_LOOKUP_FAILED"
        )

        .when(
            F.col("customer_region").isNull(),
            "CUSTOMER_REGION_UNAVAILABLE"
        )

        .otherwise("VALID")
    )

    .withColumn(
        "customer_region",

        F.coalesce(
            F.col("customer_region"),
            F.lit("UNKNOWN_REGION")
        )
    )

    .withColumn(
        "reporting_date",
        F.to_date(F.lit(reporting_date))
    )

    .withColumn(
        "campaign_rule_version",
        F.lit(rule_version)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 7 – Conversion date analysis
# MAGIC
# MAGIC
# MAGIC Step 51.29 – Validate conversion dates

# COMMAND ----------

campaign_enriched_df = (
    campaign_enriched_df

    .withColumn(
        "conversion_date_quality",

        F.when(
            F.col("conversion_status") != "CONVERTED",
            "NOT_APPLICABLE"
        )

        .when(
            F.col("conversion_date").isNull(),
            "CONVERSION_DATE_UNAVAILABLE"
        )

        .when(
            F.col("conversion_date")
            > F.col("reporting_date"),
            "FUTURE_CONVERSION_DATE"
        )

        .otherwise("VALID")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.30 – Generate monthly conversion column

# COMMAND ----------

campaign_enriched_df = (
    campaign_enriched_df

    .withColumn(
        "conversion_month",

        F.when(
            F.col("conversion_date_quality") == "VALID",

            F.trunc(
                "conversion_date",
                "month"
            )
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.31 – Generate data quality review

# COMMAND ----------

campaign_quality_df = (
    campaign_enriched_df

    .filter(
        (F.col("is_unknown") == 1)

        | (
            F.col("dimension_quality_status")
            != "VALID"
        )

        | F.col("conversion_date_quality").isin(
            "CONVERSION_DATE_UNAVAILABLE",
            "FUTURE_CONVERSION_DATE"
        )
    )

    .select(
        "campaign_id",
        "customer_id",
        "raw_conversion_status",
        "conversion_status",
        "dimension_quality_status",
        "conversion_date_quality",
        "reporting_date"
    )
)

display(campaign_quality_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 8 – Campaign KPI calculation
# MAGIC
# MAGIC
# MAGIC Step 51.32 – Create reusable campaign KPI function

# COMMAND ----------

def calculate_campaign_kpis(df, keys):

    result = (
        df.groupBy(*keys)

        .agg(
            F.count("*")
            .alias("total_participations"),

            F.countDistinct("customer_id")
            .alias("unique_customers"),

            F.sum("is_converted")
            .alias("converted_customers"),

            F.sum("is_not_converted")
            .alias("not_converted_customers"),

            F.sum("is_pending")
            .alias("pending_customers"),

            F.sum("is_unknown")
            .alias("unknown_customers"),

            F.sum("is_known_final_outcome")
            .alias("known_final_outcomes")
        )
    )

    return (
        result

        .withColumn(
            "observed_conversion_rate",

            F.when(
                F.col("known_final_outcomes") > 0,

                F.round(
                    F.col("converted_customers")
                    / F.col("total_participations")
                    * 100,
                    2
                )
            )
        )

        .withColumn(
            "known_outcome_conversion_rate",

            F.when(
                F.col("known_final_outcomes") > 0,

                F.round(
                    F.col("converted_customers")
                    / F.col("known_final_outcomes")
                    * 100,
                    2
                )
            )
        )

        .withColumn(
            "outcome_coverage_pct",

            F.round(
                F.col("known_final_outcomes")
                / F.col("total_participations")
                * 100,
                2
            )
        )

        .withColumn(
            "unknown_outcome_pct",

            F.round(
                F.col("unknown_customers")
                / F.col("total_participations")
                * 100,
                2
            )
        )

        .withColumn(
            "pending_outcome_pct",

            F.round(
                F.col("pending_customers")
                / F.col("total_participations")
                * 100,
                2
            )
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.33 – Campaign-wise conversion KPIs

# COMMAND ----------

campaign_summary_df = calculate_campaign_kpis(
    campaign_enriched_df,
    ["campaign_id", "reporting_date"]
)

display(campaign_summary_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.34 – Overall campaign conversion KPIs

# COMMAND ----------

overall_campaign_df = calculate_campaign_kpis(
    campaign_enriched_df,
    ["reporting_date"]
)

display(overall_campaign_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.35 – Understand the conversion formulas

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 9 – Region and customer analytics
# MAGIC
# MAGIC
# MAGIC Step 51.36 – Region-wise campaign KPIs

# COMMAND ----------

region_campaign_df = calculate_campaign_kpis(
    campaign_enriched_df,
    [
        "campaign_id",
        "customer_region",
        "reporting_date"
    ]
)

display(region_campaign_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.37 – Customer-wise campaign portfolio

# COMMAND ----------

customer_campaign_df = (
    campaign_enriched_df

    .groupBy(
        "customer_id",
        "reporting_date"
    )

    .agg(
        F.countDistinct("campaign_id")
        .alias("total_campaigns"),

        F.sum("is_converted")
        .alias("converted_campaigns"),

        F.sum("is_pending")
        .alias("pending_campaigns"),

        F.sum("is_unknown")
        .alias("unknown_campaigns"),

        F.collect_set("campaign_id")
        .alias("participated_campaigns")
    )
)

display(customer_campaign_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.38 – Identify multiple campaign participation

# COMMAND ----------

multi_campaign_df = (
    customer_campaign_df

    .filter(
        F.col("total_campaigns") > 1
    )
)

display(multi_campaign_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.39 – Customer engagement classification

# COMMAND ----------

customer_campaign_df = (
    customer_campaign_df

    .withColumn(
        "campaign_engagement_category",

        F.when(
            F.col("total_campaigns") >= 3,
            "MULTIPLE_CAMPAIGN_TARGET"
        )

        .when(
            F.col("total_campaigns") == 2,
            "DOUBLE_CAMPAIGN_TARGET"
        )

        .otherwise("SINGLE_CAMPAIGN_TARGET")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 10 – Monthly conversion analytics
# MAGIC
# MAGIC
# MAGIC Step 51.40 – Prepare valid monthly conversion records

# COMMAND ----------

monthly_conversion_base_df = (
    campaign_enriched_df

    .filter(
        (F.col("is_converted") == 1)

        & (
            F.col("conversion_date_quality")
            == "VALID"
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.41 – Generate monthly conversion KPIs

# COMMAND ----------

monthly_campaign_df = (
    monthly_conversion_base_df

    .groupBy(
        "campaign_id",
        "conversion_month",
        "reporting_date"
    )

    .agg(
        F.count("*")
        .alias("confirmed_conversions"),

        F.countDistinct("customer_id")
        .alias("unique_converted_customers")
    )
)

display(monthly_campaign_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.42 – Conversion date coverage

# COMMAND ----------

conversion_date_coverage_df = (
    campaign_enriched_df

    .groupBy("campaign_id")

    .agg(
        F.sum("is_converted")
        .alias("total_confirmed_conversions"),

        F.sum(
            F.when(
                F.col("conversion_date_quality") == "VALID",
                1
            ).otherwise(0)
        ).alias("dated_conversions")
    )

    .withColumn(
        "conversion_date_coverage_pct",

        F.when(
            F.col("total_confirmed_conversions") > 0,

            F.round(
                F.col("dated_conversions")
                / F.col("total_confirmed_conversions")
                * 100,
                2
            )
        )
    )
)

display(conversion_date_coverage_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 11 – Telecaller attribution and fact-to-fact join
# MAGIC
# MAGIC
# MAGIC Step 51.43 – Validate telecaller attribution

# COMMAND ----------

attribution_columns = [
    "activity_id",
    "campaign_id",
    "customer_id",
    "telecaller_id"
]

attribution_available = (
    activity_available

    and all(
        c in activity_df.columns
        for c in attribution_columns
    )
)

print(
    "Attribution columns available:",
    attribution_available
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.45 – Prepare attributable telecaller activity

# COMMAND ----------

attributed_activity_df = None
activity_total_count = None
attributed_activity_count = 0

# Enable only after verifying the attribution
# relationship with the source contract.

attribution_contract_verified = False

if activity_available:

    activity_total_count = activity_df.count()

if attribution_available and attribution_contract_verified:

    activity_cleaned_df = activity_df

    for key in attribution_columns:

        activity_cleaned_df = (
            activity_cleaned_df

            .withColumn(
                key,
                F.trim(F.col(key).cast("string"))
            )
        )

    validate_grain(
        activity_cleaned_df,
        ["activity_id"],
        "Telecaller Activity"
    )

    campaign_keys_df = (
        campaign_enriched_df

        .select(
            "campaign_id",
            "customer_id"
        )
    )

    attributed_activity_df = (
        activity_cleaned_df

        .join(
            campaign_keys_df,
            ["campaign_id", "customer_id"],
            "inner"
        )

        .filter(
            F.col("telecaller_id").isNotNull()
            & (F.col("telecaller_id") != "")
        )
    )

    attributed_activity_count = (
        attributed_activity_df.count()
    )

print("Total activities:", activity_total_count)
print("Verified attributed activities:",
      attributed_activity_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.46 – Pre-aggregate telecaller records

# COMMAND ----------

if attributed_activity_df is not None:

    activity_agg_df = (
        attributed_activity_df

        .groupBy(
            "campaign_id",
            "customer_id"
        )

        .agg(
            F.count("*")
            .alias("verified_attributed_calls"),

            F.countDistinct("telecaller_id")
            .alias("verified_telecallers")
        )
    )

    validate_grain(
        activity_agg_df,
        ["campaign_id", "customer_id"],
        "Aggregated Telecaller Activity"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.47 – Join campaign and telecaller metrics

# COMMAND ----------

if attributed_activity_df is not None:

    campaign_enriched_df = (
        campaign_enriched_df

        .join(
            activity_agg_df,
            ["campaign_id", "customer_id"],
            "left"
        )
    )

else:

    campaign_enriched_df = (
        campaign_enriched_df

        .withColumn(
            "verified_attributed_calls",
            F.lit(None).cast("long")
        )

        .withColumn(
            "verified_telecallers",
            F.lit(None).cast("long")
        )
    )

campaign_enriched_df = (
    campaign_enriched_df

    .withColumn(
        "attribution_status",

        F.when(
            F.col("verified_attributed_calls").isNotNull(),
            "VERIFIED_ATTRIBUTION"
        )

        .otherwise("UNAVAILABLE")
    )
)

assert campaign_enriched_df.count() == source_count

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.48 – Generate campaign-telecaller KPIs

# COMMAND ----------

if attributed_activity_df is not None:

    campaign_telecaller_df = (
        attributed_activity_df

        .groupBy(
            "campaign_id",
            "telecaller_id"
        )

        .agg(
            F.count("*")
            .alias("verified_attributed_calls"),

            F.countDistinct("customer_id")
            .alias("contacted_customers")
        )

        .withColumn(
            "reporting_date",
            F.to_date(F.lit(reporting_date))
        )
    )

else:

    campaign_telecaller_df = spark.createDataFrame(
        [],
        """
        campaign_id STRING,
        telecaller_id STRING,
        verified_attributed_calls LONG,
        contacted_customers LONG,
        reporting_date DATE
        """
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.49 – Generate attribution coverage report

# COMMAND ----------

attribution_coverage_df = (
    spark.createDataFrame(
        [
            (
                activity_total_count,
                attributed_activity_count,
                attribution_contract_verified,
                reporting_date
            )
        ],
        """
        total_activities LONG,
        attributed_activities LONG,
        attribution_contract_verified BOOLEAN,
        reporting_date STRING
        """
    )

    .withColumn(
        "reporting_date",
        F.to_date("reporting_date")
    )

    .withColumn(
        "attribution_coverage_pct",

        F.when(
            F.col("total_activities") > 0,

            F.round(
                F.col("attributed_activities")
                / F.col("total_activities")
                * 100,
                2
            )
        )
    )
)

display(attribution_coverage_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 12 – Campaign performance classification
# MAGIC
# MAGIC
# MAGIC Step 51.50 – Implement business performance rules

# COMMAND ----------

campaign_summary_df = (
    campaign_summary_df

    .withColumn(
        "performance_category",

        F.when(
            F.col("known_final_outcomes") == 0,
            "UNASSESSED"
        )

        .when(
            F.col("outcome_coverage_pct")
            < minimum_coverage,
            "INSUFFICIENT_COVERAGE"
        )

        .when(
            F.col("known_outcome_conversion_rate")
            >= high_performance_rate,
            "HIGH_PERFORMANCE"
        )

        .when(
            F.col("known_outcome_conversion_rate")
            >= medium_performance_rate,
            "MEDIUM_PERFORMANCE"
        )

        .otherwise("LOW_PERFORMANCE")
    )

    .withColumn(
        "campaign_rule_version",
        F.lit(rule_version)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 13 – Campaign ranking using Window Functions
# MAGIC
# MAGIC
# MAGIC Step 51.52 – Filter eligible campaigns

# COMMAND ----------

rankable_campaign_df = (
    campaign_summary_df

    .filter(
        (F.col("outcome_coverage_pct")
         >= minimum_coverage)

        & F.col(
            "known_outcome_conversion_rate"
        ).isNotNull()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.53 – Define ranking window

# COMMAND ----------

campaign_rank_window = (

    Window

    .partitionBy("reporting_date")

    .orderBy(
        F.col(
            "known_outcome_conversion_rate"
        ).desc()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.54 – Generate campaign ranking

# COMMAND ----------

campaign_ranking_df = (
    rankable_campaign_df

    .withColumn(
        "performance_rank",

        F.dense_rank()
        .over(campaign_rank_window)
    )
)

display(
    campaign_ranking_df.orderBy(
        "performance_rank",
        "campaign_id"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 14 – Expected business dashboard
# MAGIC
# MAGIC
# MAGIC Step 51.55 – Illustrative campaign performance

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.56 – Expected output for your existing source

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 15 – Business reconciliation
# MAGIC
# MAGIC
# MAGIC Step 51.57 – Validate campaign outcome totals

# COMMAND ----------

invalid_kpi_df = (
    campaign_summary_df

    .filter(
        F.col("total_participations")

        != (
            F.col("converted_customers")
            + F.col("not_converted_customers")
            + F.col("pending_customers")
            + F.col("unknown_customers")
        )
    )
)

if invalid_kpi_df.count() > 0:

    display(invalid_kpi_df)

    raise RuntimeError(
        "Campaign KPI reconciliation failed"
    )

print("Campaign KPI reconciliation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.58 – Validate total participation count

# COMMAND ----------

target_count = (
    campaign_summary_df

    .agg(
        F.sum("total_participations")
        .alias("total")
    )

    .first()["total"]
)

if source_count != target_count:

    raise RuntimeError(
        "Campaign participation count mismatch"
    )

print("Source count:", source_count)
print("Target count:", target_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.59 – Create reusable reconciliation function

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

    print(f"Reconciliation successful: {name}")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.60 – Validate business key preservation

# COMMAND ----------

reconcile(
    campaign_cleaned_df.select(
        "campaign_id",
        "customer_id",
        "conversion_status"
    ),

    campaign_enriched_df.select(
        "campaign_id",
        "customer_id",
        "conversion_status"
    ),

    "Campaign Participation Reconciliation"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.61 – Final grain validation

# COMMAND ----------

validate_grain(
    campaign_enriched_df,
    ["campaign_id", "customer_id"],
    "Campaign Customer Analysis"
)

validate_grain(
    campaign_summary_df,
    ["campaign_id", "reporting_date"],
    "Campaign Summary"
)

validate_grain(
    region_campaign_df,
    [
        "campaign_id",
        "customer_region",
        "reporting_date"
    ],
    "Region Campaign KPIs"
)

validate_grain(
    customer_campaign_df,
    ["customer_id", "reporting_date"],
    "Customer Campaign Portfolio"
)

print("Final validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 16 – Gold Layer publication
# MAGIC
# MAGIC
# MAGIC Step 51.62 – Configure target tables

# COMMAND ----------

gold_outputs = {

    "campaign_customer_analysis":
        campaign_enriched_df,

    "campaign_conversion_summary":
        campaign_summary_df,

    "campaign_overall_kpis":
        overall_campaign_df,

    "campaign_region_kpis":
        region_campaign_df,

    "customer_campaign_portfolio":
        customer_campaign_df,

    "monthly_campaign_conversion":
        monthly_campaign_df,

    "campaign_conversion_date_coverage":
        conversion_date_coverage_df,

    "campaign_performance_ranking":
        campaign_ranking_df,

    "campaign_telecaller_kpis":
        campaign_telecaller_df,

    "campaign_attribution_coverage":
        attribution_coverage_df,

    "campaign_data_quality_review":
        campaign_quality_df
}

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.63 – Publish Gold Delta tables

# COMMAND ----------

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
# MAGIC Step 51.64 – Verify Gold tables

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN insurance_dev.gold;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.65 – SQL campaign performance query

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     campaign_id,
# MAGIC     total_participations,
# MAGIC     converted_customers,
# MAGIC     unknown_customers,
# MAGIC     observed_conversion_rate,
# MAGIC     known_outcome_conversion_rate,
# MAGIC     outcome_coverage_pct,
# MAGIC     performance_category
# MAGIC
# MAGIC FROM insurance_dev.gold.campaign_conversion_summary
# MAGIC
# MAGIC ORDER BY known_outcome_conversion_rate DESC NULLS LAST;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.66 – SQL multiple campaign participation

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     total_campaigns,
# MAGIC     converted_campaigns,
# MAGIC     participated_campaigns
# MAGIC
# MAGIC FROM insurance_dev.gold.customer_campaign_portfolio
# MAGIC
# MAGIC WHERE total_campaigns > 1
# MAGIC
# MAGIC ORDER BY total_campaigns DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 17 – Historical campaign snapshot
# MAGIC
# MAGIC
# MAGIC Step 51.67 – Understand periodic snapshots

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.68 – Prepare snapshot dataset

# COMMAND ----------

snapshot_df = (
    campaign_summary_df

    .select(
        "campaign_id",
        "reporting_date",
        "total_participations",
        "converted_customers",
        "not_converted_customers",
        "pending_customers",
        "unknown_customers",
        "known_final_outcomes",
        "observed_conversion_rate",
        "known_outcome_conversion_rate",
        "outcome_coverage_pct",
        "performance_category",
        "campaign_rule_version"
    )
)

validate_grain(
    snapshot_df,
    ["campaign_id", "reporting_date"],
    "Campaign Snapshot"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.69 – Implement historical Delta MERGE

# COMMAND ----------

if not spark.catalog.tableExists(snapshot_table):

    (
        snapshot_df.write

        .format("delta")

        .saveAsTable(snapshot_table)
    )

else:

    snapshot_df.createOrReplaceTempView(
        "campaign_snapshot_staging"
    )

    spark.sql(f"""

        MERGE INTO {snapshot_table} t

        USING campaign_snapshot_staging s

        ON t.campaign_id = s.campaign_id

        AND t.reporting_date = s.reporting_date

        WHEN MATCHED THEN UPDATE SET *

        WHEN NOT MATCHED THEN INSERT *

    """)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.70 – Validate historical snapshot

# COMMAND ----------

snapshot_history_df = spark.table(snapshot_table)

validate_grain(
    snapshot_history_df,
    ["campaign_id", "reporting_date"],
    "Historical Campaign Snapshot"
)

reconcile(
    snapshot_df,

    snapshot_history_df.filter(
        F.col("reporting_date")
        == F.to_date(F.lit(reporting_date))
    ),

    "Current Campaign Snapshot"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 18 – Campaign performance trends
# MAGIC
# MAGIC
# MAGIC Step 51.71 – Define historical window

# COMMAND ----------

history_window = (

    Window

    .partitionBy("campaign_id")

    .orderBy("reporting_date")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.72 – Retrieve previous campaign performance

# COMMAND ----------

campaign_trend_df = (
    snapshot_history_df

    .withColumn(
        "previous_reporting_date",

        F.lag("reporting_date")
        .over(history_window)
    )

    .withColumn(
        "previous_conversion_rate",

        F.lag("observed_conversion_rate")
        .over(history_window)
    )

    .withColumn(
        "previous_coverage_pct",

        F.lag("outcome_coverage_pct")
        .over(history_window)
    )

    .withColumn(
        "previous_rule_version",

        F.lag("campaign_rule_version")
        .over(history_window)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.73 – Calculate conversion rate difference

# COMMAND ----------

campaign_trend_df = (
    campaign_trend_df

    .withColumn(
        "conversion_rate_change_pp",

        F.when(
            F.col("previous_rule_version")
            == F.col("campaign_rule_version"),

            F.round(
                F.col("observed_conversion_rate")
                - F.col("previous_conversion_rate"),
                2
            )
        )
    )

    .withColumn(
        "coverage_change_pp",

        F.round(
            F.col("outcome_coverage_pct")
            - F.col("previous_coverage_pct"),
            2
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.74 – Classify observed performance trend

# COMMAND ----------

campaign_trend_df = (
    campaign_trend_df

    .withColumn(
        "performance_trend",

        F.when(
            F.col("previous_reporting_date").isNull(),
            "FIRST_OBSERVATION"
        )

        .when(
            F.col("previous_rule_version")
            != F.col("campaign_rule_version"),
            "RULE_CHANGED"
        )

        .when(
            F.col("conversion_rate_change_pp").isNull(),
            "UNASSESSED"
        )

        .when(
            F.col("conversion_rate_change_pp") > 0,
            "OBSERVED_RATE_INCREASED"
        )

        .when(
            F.col("conversion_rate_change_pp") < 0,
            "OBSERVED_RATE_DECREASED"
        )

        .otherwise("UNCHANGED")
    )
)

display(campaign_trend_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.75 – Publish historical trends

# COMMAND ----------

(
    campaign_trend_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(
        f"{catalog}.gold.campaign_conversion_trends"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.77 – Identify affected campaign participation

# COMMAND ----------

affected_keys_df = spark.createDataFrame(
    [
        ("CMP01", "C104")
    ],
    ["campaign_id", "customer_id"]
)

affected_keys_df = affected_keys_df.distinct()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.78 – Prepare incremental data

# COMMAND ----------

incremental_campaign_df = (
    campaign_enriched_df

    .join(
        affected_keys_df,
        ["campaign_id", "customer_id"],
        "inner"
    )
)

validate_grain(
    incremental_campaign_df,
    ["campaign_id", "customer_id"],
    "Incremental Campaign Records"
)

display(incremental_campaign_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.79 – Validate incremental reporting date

# COMMAND ----------

target_dates = (
    spark.table(analysis_table)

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
        "Reporting date changed. Full refresh required."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.80 – Execute Delta MERGE

# COMMAND ----------

if incremental_campaign_df.count() == 0:

    print("No matching incremental records")

else:

    incremental_campaign_df.createOrReplaceTempView(
        "incremental_campaign_staging"
    )

    spark.sql(f"""

        MERGE INTO {analysis_table} t

        USING incremental_campaign_staging s

        ON t.campaign_id = s.campaign_id

        AND t.customer_id = s.customer_id

        WHEN MATCHED THEN UPDATE SET *

        WHEN NOT MATCHED THEN INSERT *

    """)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 20 – Idempotency testing
# MAGIC
# MAGIC
# MAGIC Step 51.83 – Capture Delta version

# COMMAND ----------

previous_version = (
    spark.sql(
        f"DESCRIBE HISTORY {analysis_table}"
    )

    .orderBy(F.desc("version"))

    .select("version")

    .first()[0]
)

print("Previous version:", previous_version)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.84 – Rerun incremental MERGE
# MAGIC
# MAGIC
# MAGIC Execute Step 51.80 again using the same incremental records.

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.85 – Compare previous and current data

# COMMAND ----------

before_df = (
    spark.read

    .option(
        "versionAsOf",
        previous_version
    )

    .table(analysis_table)
)

after_df = spark.table(analysis_table)

reconcile(
    before_df,
    after_df,
    "Campaign Idempotency"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 21 – Audit logging
# MAGIC
# MAGIC
# MAGIC Step 51.86 – Create audit table

# COMMAND ----------

spark.sql(f"""

CREATE TABLE IF NOT EXISTS {audit_table} (

    run_id STRING,

    reporting_date DATE,

    source_count BIGINT,

    target_count BIGINT,

    converted_count BIGINT,

    unknown_count BIGINT,

    attributed_activity_count BIGINT,

    processing_status STRING,

    execution_seconds DOUBLE,

    error_message STRING,

    execution_timestamp TIMESTAMP

)

USING DELTA

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.87 – Calculate audit metrics

# COMMAND ----------

audit_metrics = (
    campaign_enriched_df

    .agg(
        F.count("*")
        .alias("target_count"),

        F.sum("is_converted")
        .alias("converted_count"),

        F.sum("is_unknown")
        .alias("unknown_count")
    )

    .first()
)

processing_status = (

    "PARTIAL_SUCCESS"

    if (
        audit_metrics["unknown_count"] > 0

        or not attribution_contract_verified

        or campaign_quality_df.count() > 0
    )

    else "SUCCESS"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.88 – Create reusable audit function

# COMMAND ----------

def write_campaign_audit(
    status,
    source_rows=None,
    target_rows=None,
    converted_rows=None,
    unknown_rows=None,
    attributed_rows=None,
    error_message=None
):

    elapsed = (
        datetime.now(timezone.utc) - start_time
    ).total_seconds()

    audit_df = spark.createDataFrame(
        [
            (
                run_id,
                reporting_date,
                source_rows,
                target_rows,
                converted_rows,
                unknown_rows,
                attributed_rows,
                status,
                elapsed,
                error_message
            )
        ],
        """
        run_id STRING,
        reporting_date STRING,
        source_count LONG,
        target_count LONG,
        converted_count LONG,
        unknown_count LONG,
        attributed_activity_count LONG,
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
# MAGIC Step 51.89 – Write audit record

# COMMAND ----------

write_campaign_audit(

    status=processing_status,

    source_rows=source_count,

    target_rows=audit_metrics["target_count"],

    converted_rows=audit_metrics["converted_count"],

    unknown_rows=audit_metrics["unknown_count"],

    attributed_rows=attributed_activity_count
)

print("Pipeline status:", processing_status)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.90 – Verify audit history

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.campaign_conversion_audit
# MAGIC
# MAGIC ORDER BY execution_timestamp DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.92 – Special recovery: Missing Campaign Fact

# COMMAND ----------

spark.sql(
    "SHOW TABLES IN insurance_dev.mart"
).show(truncate=False)

spark.table(
    "insurance_dev.bronze.campaign_customer_raw"
).printSchema()

# COMMAND ----------

display(
    spark.table(
        "insurance_dev.bronze.campaign_customer_raw"
    ).limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 51.93 – Special recovery: Duplicate campaign records

# COMMAND ----------

display(
    campaign_cleaned_df

    .join(
        duplicate_campaign_df.select(
            "campaign_id",
            "customer_id"
        ),

        ["campaign_id", "customer_id"],

        "inner"
    )

    .orderBy(
        "campaign_id",
        "customer_id",
        F.desc_nulls_last("source_updated_at")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC If source timestamps are reliable, use the following window pattern in the upstream fact recovery.

# COMMAND ----------

latest_window = (

    Window

    .partitionBy(
        "campaign_id",
        "customer_id"
    )

    .orderBy(
        F.col("source_updated_at")
        .desc_nulls_last()
    )
)

# COMMAND ----------

latest_candidate_df = (
    campaign_cleaned_df

    .withColumn(
        "latest_rank",
        F.dense_rank().over(latest_window)
    )

    .filter("latest_rank = 1")

    .drop("latest_rank")

    .distinct()
)

validate_grain(
    latest_candidate_df,
    ["campaign_id", "customer_id"],
    "Latest Campaign Candidates"
)