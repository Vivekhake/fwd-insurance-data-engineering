# Databricks notebook source
# MAGIC %md
# MAGIC 41.7 Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timezone
import uuid

run_id = str(uuid.uuid4())

# COMMAND ----------

# MAGIC %md
# MAGIC 41.8 Define configurations

# COMMAND ----------

source_table = "insurance_dev.bronze.claims_raw"

silver_table = "insurance_dev.silver.claims_cleaned"

policy_table = "insurance_dev.silver.policy_transformed"

customer_table = "insurance_dev.mart.dim_customer"

product_table = "insurance_dev.mart.dim_product"

agent_table = "insurance_dev.mart.dim_agent"

date_table = "insurance_dev.mart.dim_date"

target_table = "insurance_dev.mart.fact_claim"

quarantine_table = (
    "insurance_dev.quarantine.claim_fact_rejected"
)

audit_table = "insurance_dev.operations.claim_fact_audit"

# COMMAND ----------

# MAGIC %md
# MAGIC 41.9 Read source data

# COMMAND ----------

claims_raw_df = spark.table(source_table)

display(claims_raw_df)

claims_raw_df.printSchema()

print("Source count:", claims_raw_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC 41.10 Dynamic source column mapping

# COMMAND ----------

policy_currency_lookup = (
    spark.table(
        "insurance_dev.silver.policy_transformed"
    )
    .select(
        F.trim(
            F.col("policy_id").cast("string")
        ).alias("policy_id"),

        F.upper(
            F.trim("currency")
        ).alias("currency")
    )
    .distinct()
)

duplicate_keys = (
    policy_currency_lookup
    .groupBy("policy_id")
    .count()
    .filter(F.col("count") > 1)
)

if duplicate_keys.count() > 0:
    raise RuntimeError(
        "Conflicting policy currency values"
    )

if "currency" not in claims_mapped_df.columns:

    claims_mapped_df = claims_mapped_df.withColumn(
        "policy_id",
        F.trim(F.col("policy_id").cast("string"))
    )

    before_count = claims_mapped_df.count()

    claims_mapped_df = claims_mapped_df.join(
        policy_currency_lookup,
        "policy_id",
        "left"
    )

    assert claims_mapped_df.count() == before_count

print("Currency enrichment completed")

# COMMAND ----------

column_mapping = {

    "claim_id": ["claim_id"],

    "policy_id": ["policy_id"],

    "claim_date": [
        "claim_date",
        "submitted_date"
    ],

    "claim_amount": [
        "claim_amount",
        "amount",
        "claimed_amount"
    ],

    "claim_status": [
        "claim_status",
        "status"
    ],

    "approved_amount": [
        "approved_amount"
    ],

    "settled_amount": [
        "settled_amount",
        "settlement_amount"
    ],

    "approval_date": [
        "approval_date",
        "approved_date"
    ],

    "settlement_date": [
        "settlement_date",
        "settled_date"
    ],

    "currency": ["currency"],

    "updated_at": ["updated_at"],

    "_ingestion_timestamp": [
        "_ingestion_timestamp"
    ]

}

# COMMAND ----------

# MAGIC %md
# MAGIC Create a reusable mapping function:

# COMMAND ----------

def map_source_columns(df, mapping):

    for target_column, candidates in mapping.items():

        available = [
            c for c in candidates
            if c in df.columns
        ]

        if len(available) > 1:

            raise RuntimeError(
                f"Ambiguous mapping: {target_column}"
            )

        if available:

            source_column = available[0]

            if source_column != target_column:

                df = df.withColumnRenamed(
                    source_column,
                    target_column
                )

            print(
                f"{source_column} -> {target_column}"
            )

        else:

            print(
                f"Unavailable: {target_column}"
            )

    return df

# COMMAND ----------

# MAGIC %md
# MAGIC Execute:

# COMMAND ----------

claims_mapped_df = map_source_columns(
    claims_raw_df,
    column_mapping
)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.11 Validate mandatory columns

# COMMAND ----------

required_columns = [
    "claim_id",
    "policy_id",
    "claim_date",
    "claim_amount",
    "claim_status",
    "updated_at",
    "_ingestion_timestamp"
]

missing_columns = [
    c for c in required_columns
    if c not in claims_mapped_df.columns
]

if missing_columns:
    raise RuntimeError(
        f"Missing mandatory columns: {missing_columns}"
    )

print("Mandatory column validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 41.11.1 – Currency enrichment

# COMMAND ----------

from pyspark.sql import functions as F

policy_currency_df = (
    spark.table(
        "insurance_dev.silver.policy_transformed"
    )
    .select(
        F.trim(
            F.col("policy_id").cast("string")
        ).alias("policy_id"),

        F.upper(
            F.trim("currency")
        ).alias("currency")
    )
    .distinct()
)

duplicates = (
    policy_currency_df
    .groupBy("policy_id")
    .count()
    .filter(F.col("count") > 1)
)

if duplicates.count() > 0:
    raise RuntimeError("Conflicting policy currencies")

claims_mapped_df = claims_mapped_df.withColumn(
    "policy_id",
    F.trim(F.col("policy_id").cast("string"))
)

if "currency" not in claims_mapped_df.columns:

    claims_mapped_df = claims_mapped_df.join(
        policy_currency_df,
        "policy_id",
        "left"
    )

print("Currency enrichment completed")

display(claims_mapped_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 41.11.2 – Verify currency

# COMMAND ----------

claims_mapped_df.printSchema()

display(
    claims_mapped_df
    .groupBy("currency")
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.12 Handle optional columns

# COMMAND ----------

optional_columns = {

    "approved_amount": "decimal(18,2)",

    "settled_amount": "decimal(18,2)",

    "approval_date": "date",

    "settlement_date": "date",

    "claim_status": "string"

}

for column_name, data_type in optional_columns.items():

    if column_name not in claims_mapped_df.columns:

        claims_mapped_df = (
            claims_mapped_df.withColumn(
                column_name,
                F.lit(None).cast(data_type)
            )
        )

# COMMAND ----------

# MAGIC %md
# MAGIC 41.13 Data cleaning and standardization

# COMMAND ----------

claims_cleaned_df = claims_mapped_df.select(

    F.trim(
        F.col("claim_id").cast("string")
    ).alias("claim_id"),

    F.trim(
        F.col("policy_id").cast("string")
    ).alias("policy_id"),

    F.expr(
        "try_cast(claim_date AS DATE)"
    ).alias("claim_date"),

    F.expr(
        "try_cast(claim_amount AS DECIMAL(18,2))"
    ).alias("claim_amount"),

    F.expr(
        "try_cast(approved_amount AS DECIMAL(18,2))"
    ).alias("approved_amount"),

    F.expr(
        "try_cast(settled_amount AS DECIMAL(18,2))"
    ).alias("settled_amount"),

    F.expr(
        "try_cast(approval_date AS DATE)"
    ).alias("approval_date"),

    F.expr(
        "try_cast(settlement_date AS DATE)"
    ).alias("settlement_date"),

    F.coalesce(
        F.upper(F.trim("claim_status")),
        F.lit("UNKNOWN")
    ).alias("claim_status"),

    F.upper(
        F.trim("currency")
    ).alias("currency"),

    F.expr(
        "try_cast(updated_at AS TIMESTAMP)"
    ).alias("updated_at"),

    "_ingestion_timestamp"

)

display(claims_cleaned_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.14 Standardize claim status

# COMMAND ----------

claims_cleaned_df = claims_cleaned_df.withColumn(

    "claim_status",

    F.when(
        F.trim("claim_status") == "",
        "UNKNOWN"
    ).otherwise(
        F.col("claim_status")
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Check actual source values:

# COMMAND ----------

display(
    claims_cleaned_df
    .groupBy("claim_status")
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Part B – Deduplication and data quality
# MAGIC 41.15 Validate claim identifiers

# COMMAND ----------

invalid_keys_df = claims_cleaned_df.filter(

    F.col("claim_id").isNull()

    |

    (F.col("claim_id") == "")

    |

    F.col("updated_at").isNull()

)

if invalid_keys_df.count() > 0:

    display(invalid_keys_df)

    raise RuntimeError(
        "Invalid claim ID or ordering timestamp"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 41.16 Remove exact duplicates

# COMMAND ----------

claims_cleaned_df = claims_cleaned_df.distinct()

# COMMAND ----------

# MAGIC %md
# MAGIC Check conflicting versions:

# COMMAND ----------

conflicts_df = (

    claims_cleaned_df

    .groupBy(
        "claim_id",
        "updated_at",
        "_ingestion_timestamp"
    )

    .count()

    .filter(F.col("count") > 1)

)

if conflicts_df.count() > 0:

    raise RuntimeError(
        "Conflicting claim versions detected"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 41.17 Apply ROW_NUMBER window function

# COMMAND ----------

claim_window = (

    Window.partitionBy("claim_id")

    .orderBy(

        F.col("updated_at").desc_nulls_last(),

        F.col(
            "_ingestion_timestamp"
        ).desc_nulls_last()

    )

)

claims_latest_df = (

    claims_cleaned_df

    .withColumn(
        "rn",
        F.row_number().over(claim_window)
    )

    .filter(F.col("rn") == 1)

    .drop("rn")

)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.18 Implement data quality rules

# COMMAND ----------

allowed_statuses = [

    "PENDING",
    "UNDER_REVIEW",
    "APPROVED",
    "REJECTED",
    "SETTLED",
    "UNKNOWN"

]

claims_validated_df = claims_latest_df.withColumn(

    "_dq_errors",

    F.array(

        F.when(
            F.col("policy_id").isNull() |
            (F.col("policy_id") == ""),
            F.lit("INVALID_POLICY_ID")
        ),

        F.when(
            F.col("claim_date").isNull(),
            F.lit("INVALID_CLAIM_DATE")
        ),

        F.when(
            F.col("claim_amount").isNull() |
            (F.col("claim_amount") < 0),
            F.lit("INVALID_CLAIM_AMOUNT")
        ),

        F.when(
            F.col("approved_amount") < 0,
            F.lit("INVALID_APPROVED_AMOUNT")
        ),

        F.when(
            F.col("settled_amount") < 0,
            F.lit("INVALID_SETTLED_AMOUNT")
        ),

        F.when(
            ~F.col("claim_status").isin(
                allowed_statuses
            ),
            F.lit("INVALID_CLAIM_STATUS")
        ),

        F.when(
            F.col("approval_date") <
            F.col("claim_date"),
            F.lit("INVALID_APPROVAL_DATE")
        ),

        F.when(
            F.col("settlement_date") <
            F.col("claim_date"),
            F.lit("INVALID_SETTLEMENT_DATE")
        ),

        F.when(
            F.col("settlement_date") <
            F.col("approval_date"),
            F.lit("INVALID_LIFECYCLE_SEQUENCE")
        ),

        F.when(
            F.col("currency").isNull() |
            (~F.col("currency").rlike("^[A-Z]{3}$")),
            F.lit("INVALID_CURRENCY")
        )

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Remove NULL array elements:

# COMMAND ----------

claims_validated_df = (

    claims_validated_df.withColumn(

        "_dq_errors",

        F.expr(
            "filter(_dq_errors, x -> x IS NOT NULL)"
        )

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.19 Separate valid and rejected records

# COMMAND ----------

claims_valid_df = claims_validated_df.filter(

    F.size("_dq_errors") == 0

)

claims_rejected_df = claims_validated_df.filter(

    F.size("_dq_errors") > 0

)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.20 Validate record counts

# COMMAND ----------

source_count = claims_latest_df.count()

dq_valid_count = claims_valid_df.count()

dq_rejected_count = claims_rejected_df.count()

assert source_count == (

    dq_valid_count + dq_rejected_count

)

print("Source:", source_count)

print("Valid:", dq_valid_count)

print("Rejected:", dq_rejected_count)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.21 Write Silver table

# COMMAND ----------

(
    claims_valid_df

    .drop("_dq_errors")

    .write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(silver_table)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify:

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.silver.claims_cleaned;

# COMMAND ----------

# MAGIC %md
# MAGIC Part C – Policy and Dimension lookups
# MAGIC 41.22 Read required tables

# COMMAND ----------

claims_df = spark.table(silver_table)

policy_df = spark.table(policy_table)

customer_df = spark.table(customer_table)

product_df = spark.table(product_table)

agent_df = spark.table(agent_table)

date_df = spark.table(date_table)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.23 Create reusable key validation function

# COMMAND ----------

def validate_unique_key(df, key):

    invalid_count = df.filter(

        F.col(key).isNull() |

        (F.trim(F.col(key).cast("string")) == "")

    ).count()

    duplicate_count = (

        df.groupBy(key)

        .count()

        .filter(F.col("count") > 1)

        .count()

    )

    if invalid_count > 0 or duplicate_count > 0:

        raise RuntimeError(
            f"Key validation failed: {key}"
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Why: Duplicate lookup keys can multiply claim records during joins and produce incorrect financial totals.
# MAGIC 41.24 Prepare Policy lookup

# COMMAND ----------

policy_lookup = policy_df.select(

    F.col("policy_id").cast("string")
     .alias("policy_id"),

    "customer_id",

    "product_id",

    "agent_id"

).distinct()

validate_unique_key(
    policy_lookup,
    "policy_id"
)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.25 Join Claims with Policy data

# COMMAND ----------

claims_policy_df = claims_df.join(

    policy_lookup,

    "policy_id",

    "left"

)

assert claims_policy_df.count() == dq_valid_count

# COMMAND ----------

# MAGIC %md
# MAGIC 41.26 Implement historical dimension lookup

# COMMAND ----------

from pyspark.sql import functions as F

def historical_lookup(
    fact_df,
    dimension_df,
    business_key,
    surrogate_key,
    event_date
):

    source_count = fact_df.count()

    fact_df = fact_df.withColumn(
        business_key,
        F.trim(F.col(business_key).cast("string"))
    )

    dimension_df = dimension_df.withColumn(
        business_key,
        F.trim(F.col(business_key).cast("string"))
    )

    f = fact_df.alias("f")
    d = dimension_df.alias("d")

    join_condition = (
        (
            F.col(f"f.{business_key}") ==
            F.col(f"d.{business_key}")
        )
        &
        (
            F.col(f"f.{event_date}").cast("timestamp") >=
            F.col("d.effective_start_date")
        )
        &
        (
            F.col("d.effective_end_date").isNull()
            |
            (
                F.col(f"f.{event_date}").cast("timestamp") <
                F.col("d.effective_end_date")
            )
        )
    )

    historical_df = (
        f.join(d, join_condition, "left")
        .select(
            "f.*",
            F.col(f"d.{surrogate_key}").alias(
                surrogate_key
            )
        )
    )

    if historical_df.count() != source_count:
        raise RuntimeError(
            "Historical lookup created duplicate records"
        )

    current_lookup = (
        dimension_df
        .filter(F.col("is_active") == True)
        .select(
            business_key,
            F.col(surrogate_key).alias("_current_sk")
        )
    )

    validate_unique_key(
        current_lookup,
        business_key
    )

    result_df = historical_df.join(
        current_lookup,
        business_key,
        "left"
    )

    result_df = result_df.withColumn(
        f"{surrogate_key}_lookup_method",

        F.when(
            F.col(surrogate_key).isNotNull(),
            F.lit("HISTORICAL")
        )
        .when(
            F.col("_current_sk").isNotNull(),
            F.lit("CURRENT_FALLBACK")
        )
        .otherwise(F.lit("NOT_FOUND"))
    )

    result_df = (
        result_df
        .withColumn(
            surrogate_key,
            F.coalesce(
                F.col(surrogate_key),
                F.col("_current_sk")
            )
        )
        .drop("_current_sk")
    )

    if result_df.count() != source_count:
        raise RuntimeError(
            "Dimension lookup count mismatch"
        )

    return result_df

print("Historical lookup function updated")

# COMMAND ----------

from pyspark.sql import functions as F

required_variables = [
    "claims_policy_df",
    "customer_df",
    "agent_df"
]

for name in required_variables:
    if name in globals():
        print(f"{name}: AVAILABLE")
    else:
        print(f"{name}: NOT AVAILABLE")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 41.26.1 – Verify business key references

# COMMAND ----------

for key, dim_df in [
    ("customer_id", customer_df),
    ("agent_id", agent_df)
]:

    fact_keys = claims_policy_df.select(
        F.trim(
            F.col(key).cast("string")
        ).alias(key)
    )

    dimension_keys = dim_df.select(
        F.trim(
            F.col(key).cast("string")
        ).alias(key)
    ).distinct()

    missing_df = fact_keys.join(
        dimension_keys,
        key,
        "left_anti"
    )

    print(f"Missing {key} references:",
          missing_df.count())

    display(missing_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 41.26.2 – Check historical date coverage

# COMMAND ----------

display(
    claims_policy_df.agg(
        F.min("claim_date").alias("min_claim_date"),
        F.max("claim_date").alias("max_claim_date")
    )
)

for name, df in [
    ("Customer", customer_df),
    ("Agent", agent_df)
]:

    print(name, "Dimension")

    display(
        df.agg(
            F.min("effective_start_date").alias("min_start"),
            F.max("effective_start_date").alias("max_start")
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 2. Step 41.26.3 – Verify actual Dimension dates

# COMMAND ----------

display(spark.sql("""
SELECT
    'CUSTOMER' AS dimension_name,
    COUNT(*) AS total_records,
    MIN(effective_start_date) AS min_start_date,
    MAX(effective_start_date) AS max_start_date
FROM insurance_dev.mart.dim_customer

UNION ALL

SELECT
    'AGENT' AS dimension_name,
    COUNT(*) AS total_records,
    MIN(effective_start_date) AS min_start_date,
    MAX(effective_start_date) AS max_start_date
FROM insurance_dev.mart.dim_agent
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC 3. Step 41.26.4 – Verify business keys

# COMMAND ----------

from pyspark.sql import functions as F

for key, table in [
    ("customer_id", "insurance_dev.mart.dim_customer"),
    ("agent_id", "insurance_dev.mart.dim_agent")
]:

    fact_keys = claims_policy_df.select(
        F.trim(F.col(key).cast("string")).alias(key)
    )

    dim_keys = spark.table(table).select(
        F.trim(F.col(key).cast("string")).alias(key)
    ).distinct()

    missing_count = fact_keys.join(
        dim_keys, key, "left_anti"
    ).count()

    print(f"Missing {key}: {missing_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC 41.27 Customer Dimension lookup

# COMMAND ----------

customer_df = spark.table(
    "insurance_dev.mart.dim_customer"
)

claims_customer_df = historical_lookup(
    claims_policy_df,
    customer_df,
    "customer_id",
    "customer_sk",
    "claim_date"
)

display(
    claims_customer_df
    .groupBy("customer_sk_lookup_method")
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.28 Product Dimension lookup

# COMMAND ----------

product_lookup = (
    spark.table(
        "insurance_dev.mart.dim_product"
    )
    .select(
        F.trim(
            F.col("product_id").cast("string")
        ).alias("product_id"),
        "product_sk"
    )
)

validate_unique_key(
    product_lookup,
    "product_id"
)

claims_product_df = (
    claims_customer_df
    .withColumn(
        "product_id",
        F.trim(F.col("product_id").cast("string"))
    )
    .join(
        F.broadcast(product_lookup),
        "product_id",
        "left"
    )
)

print("Product lookup completed")

display(claims_product_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.29 Agent Dimension lookup

# COMMAND ----------

agent_df = spark.table(
    "insurance_dev.mart.dim_agent"
)

claims_agent_df = historical_lookup(
    claims_product_df,
    agent_df,
    "agent_id",
    "agent_sk",
    "claim_date"
)

display(
    claims_agent_df
    .groupBy("agent_sk_lookup_method")
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 41.29.1 – Validate recovered surrogate keys

# COMMAND ----------

display(
    claims_agent_df.agg(

        F.count("*").alias("total_claims"),

        F.count(
            F.when(
                F.col("customer_sk").isNull(), 1
            )
        ).alias("missing_customer_sk"),

        F.count(
            F.when(
                F.col("agent_sk").isNull(), 1
            )
        ).alias("missing_agent_sk"),

        F.count(
            F.when(
                F.col("product_sk").isNull(), 1
            )
        ).alias("missing_product_sk")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.30 Role-playing Date Dimension
# MAGIC We have multiple dates in the Claims Fact Table.

# COMMAND ----------

from pyspark.sql import functions as F

date_lookup = (
    spark.table("insurance_dev.mart.dim_date")
    .select("full_date", "date_sk")
)

validate_unique_key(
    date_lookup,
    "full_date"
)

# Use recovered Agent DataFrame
claims_enriched_df = claims_agent_df

before_count = claims_enriched_df.count()

date_mapping = [
    ("claim_date", "claim_date_sk"),
    ("approval_date", "approval_date_sk"),
    ("settlement_date", "settlement_date_sk")
]

for date_column, sk_column in date_mapping:

    lookup_df = date_lookup.select(
        F.col("full_date").alias(date_column),
        F.col("date_sk").alias(sk_column)
    )

    claims_enriched_df = (
        claims_enriched_df
        .drop(sk_column)
        .join(
            F.broadcast(lookup_df),
            date_column,
            "left"
        )
    )

assert claims_enriched_df.count() == before_count

print("Date Dimension lookup successful")

display(claims_enriched_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 41.30.1 – Verify lookup method columns

# COMMAND ----------

required_columns = [
    "customer_sk_lookup_method",
    "agent_sk_lookup_method"
]

missing_columns = [
    c for c in required_columns
    if c not in claims_enriched_df.columns
]

if missing_columns:
    raise RuntimeError(
        f"Missing columns: {missing_columns}"
    )

print("Both lookup method columns available")

display(
    claims_enriched_df.groupBy(
        "customer_sk_lookup_method",
        "agent_sk_lookup_method"
    ).count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Apply the function:

# COMMAND ----------

claims_enriched_df = date_dimension_lookup(

    claims_agent_df,

    "claim_date",

    "claim_date_sk"

)

claims_enriched_df = date_dimension_lookup(

    claims_enriched_df,

    "approval_date",

    "approval_date_sk"

)

claims_enriched_df = date_dimension_lookup(

    claims_enriched_df,

    "settlement_date",

    "settlement_date_sk"

)

assert claims_enriched_df.count() == dq_valid_count

# COMMAND ----------

# MAGIC %md
# MAGIC 41.31 Validate dimension references

# COMMAND ----------

claims_enriched_df = claims_enriched_df.withColumn(
    "_dq_errors",

    F.filter(
        F.array(

            F.when(
                F.col("customer_sk").isNull(),
                "CUSTOMER_NOT_FOUND"
            ),

            F.when(
                F.col("product_sk").isNull(),
                "PRODUCT_NOT_FOUND"
            ),

            F.when(
                F.col("agent_sk").isNull(),
                "AGENT_NOT_FOUND"
            ),

            F.when(
                F.col("claim_date_sk").isNull(),
                "CLAIM_DATE_NOT_FOUND"
            ),

            F.when(
                F.col("approval_date").isNotNull()
                &
                F.col("approval_date_sk").isNull(),
                "APPROVAL_DATE_NOT_FOUND"
            ),

            F.when(
                F.col("settlement_date").isNotNull()
                &
                F.col("settlement_date_sk").isNull(),
                "SETTLEMENT_DATE_NOT_FOUND"
            ),

            F.when(
                F.col("customer_sk_lookup_method").isNull(),
                "CUSTOMER_LOOKUP_METHOD_MISSING"
            ),

            F.when(
                F.col("agent_sk_lookup_method").isNull(),
                "AGENT_LOOKUP_METHOD_MISSING"
            )

        ),
        lambda x: x.isNotNull()
    )
)

fact_valid_df = claims_enriched_df.filter(
    F.size("_dq_errors") == 0
)

dimension_rejected_df = claims_enriched_df.filter(
    F.size("_dq_errors") > 0
)

print("Valid claims:", fact_valid_df.count())

print(
    "Dimension rejected claims:",
    dimension_rejected_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 41.31.1 – Final column verification

# COMMAND ----------

display(
    fact_valid_df.select(
        "claim_id",
        "customer_sk",
        "agent_sk",
        "customer_sk_lookup_method",
        "agent_sk_lookup_method"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.32 Quarantine invalid records

# COMMAND ----------

all_rejected_df = claims_rejected_df.unionByName(
    dimension_rejected_df,
    allowMissingColumns=True
)

source_count = claims_latest_df.count()

valid_count = fact_valid_df.count()

rejected_count = all_rejected_df.count()

assert source_count == valid_count + rejected_count

print("Source count:", source_count)
print("Valid count:", valid_count)
print("Rejected count:", rejected_count)

# COMMAND ----------

(
    all_rejected_df

    .withColumn(
        "_quarantine_status",
        F.lit("PENDING")
    )

    .withColumn(
        "_run_id",
        F.lit(run_id)
    )

    .withColumn(
        "_quarantine_timestamp",
        F.current_timestamp()
    )

    .write

    .format("delta")

    .option("mergeSchema", "true")

    .mode("overwrite")

    .saveAsTable(quarantine_table)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check rejected records:

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     claim_id,
# MAGIC     policy_id,
# MAGIC     _dq_errors
# MAGIC FROM insurance_dev.quarantine.claim_fact_rejected;

# COMMAND ----------

# MAGIC %md
# MAGIC Part D – Business transformations
# MAGIC 41.33 Calculate claim approval duration

# COMMAND ----------

fact_claim_df = fact_valid_df.withColumn(

    "approval_days",

    F.datediff(

        F.col("approval_date"),

        F.col("claim_date")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.34 Calculate claim settlement duration

# COMMAND ----------

fact_claim_df = fact_claim_df.withColumn(

    "settlement_days",

    F.datediff(

        F.col("settlement_date"),

        F.col("claim_date")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.35 Calculate approval-to-settlement duration

# COMMAND ----------

fact_claim_df = fact_claim_df.withColumn(

    "approval_to_settlement_days",

    F.datediff(

        F.col("settlement_date"),

        F.col("approval_date")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.36 Generate claim status indicators

# COMMAND ----------

status_config = {

    "is_approved": ["APPROVED", "SETTLED"],

    "is_rejected": ["REJECTED"],

    "is_pending": ["PENDING", "UNDER_REVIEW"],

    "is_settled": ["SETTLED"],

    "is_unknown": ["UNKNOWN"]

}

for column_name, statuses in status_config.items():

    fact_claim_df = fact_claim_df.withColumn(

        column_name,

        F.when(

            F.col("claim_status").isin(statuses),

            1

        ).otherwise(0)

    )

# COMMAND ----------

# MAGIC %md
# MAGIC 41.37 Calculate claim approval percentage

# COMMAND ----------

fact_claim_df = fact_claim_df.withColumn(

    "claim_approval_percentage",

    F.when(

        F.col("claim_amount") > 0,

        F.round(

            F.col("approved_amount") * 100 /

            F.col("claim_amount"),

            2

        )

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.38 Generate surrogate key

# COMMAND ----------

fact_claim_df = fact_claim_df.withColumn(

    "claim_sk",

    F.sha2(

        F.concat(

            F.lit("CLAIM|"),

            F.col("claim_id")

        ),

        256

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.39 Prepare final Fact Table columns

# COMMAND ----------

fact_claim_df = fact_claim_df.select(

    "claim_sk",

    "claim_id",

    "policy_id",

    "customer_sk",

    "product_sk",

    "agent_sk",

    "claim_date_sk",

    "approval_date_sk",

    "settlement_date_sk",

    "claim_amount",

    "approved_amount",

    "settled_amount",

    "claim_status",

    "approval_days",

    "settlement_days",

    "approval_to_settlement_days",

    "claim_approval_percentage",

    "is_approved",

    "is_rejected",

    "is_pending",

    "is_settled",

    "is_unknown",

    "currency",
    "customer_sk_lookup_method",
    "agent_sk_lookup_method",

    F.col("updated_at").alias("source_updated_at")

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 41.39.1 – Identify missing columns

# COMMAND ----------

required_columns = [
    "customer_sk_lookup_method",
    "agent_sk_lookup_method"
]

for name in [
    "claims_customer_df",
    "claims_agent_df",
    "claims_enriched_df",
    "fact_valid_df"
]:

    df = globals().get(name)

    if df is not None:
        missing = [
            c for c in required_columns
            if c not in df.columns
        ]

        print(f"{name}: Missing columns = {missing}")

# COMMAND ----------

# MAGIC %md
# MAGIC 41.40 Generate record hash

# COMMAND ----------

tracked_columns = [

    c for c in fact_claim_df.columns

    if c not in ["claim_sk", "claim_id"]

]

fact_claim_df = fact_claim_df.withColumn(

    "record_hash",

    F.sha2(

        F.to_json(

            F.struct(
                *[F.col(c) for c in tracked_columns]
            ),

            {"ignoreNullFields": "false"}

        ),

        256

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Part E – Claims Fact Table implementation
# MAGIC 41.41 Create Fact Table

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.mart.fact_claim
# MAGIC (
# MAGIC
# MAGIC     claim_sk STRING NOT NULL,
# MAGIC
# MAGIC     claim_id STRING NOT NULL,
# MAGIC
# MAGIC     policy_id STRING NOT NULL,
# MAGIC
# MAGIC     customer_sk STRING NOT NULL,
# MAGIC
# MAGIC     product_sk STRING NOT NULL,
# MAGIC
# MAGIC     agent_sk STRING NOT NULL,
# MAGIC
# MAGIC     claim_date_sk INT NOT NULL,
# MAGIC
# MAGIC     approval_date_sk INT,
# MAGIC
# MAGIC     settlement_date_sk INT,
# MAGIC
# MAGIC     claim_amount DECIMAL(18,2),
# MAGIC
# MAGIC     approved_amount DECIMAL(18,2),
# MAGIC
# MAGIC     settled_amount DECIMAL(18,2),
# MAGIC
# MAGIC     claim_status STRING,
# MAGIC
# MAGIC     approval_days INT,
# MAGIC
# MAGIC     settlement_days INT,
# MAGIC
# MAGIC     approval_to_settlement_days INT,
# MAGIC
# MAGIC     claim_approval_percentage DECIMAL(18,2),
# MAGIC
# MAGIC     is_approved INT,
# MAGIC
# MAGIC     is_rejected INT,
# MAGIC
# MAGIC     is_pending INT,
# MAGIC
# MAGIC     is_settled INT,
# MAGIC
# MAGIC     is_unknown INT,
# MAGIC
# MAGIC     currency STRING,
# MAGIC
# MAGIC     source_updated_at TIMESTAMP,
# MAGIC
# MAGIC     record_hash STRING,
# MAGIC
# MAGIC     created_at TIMESTAMP,
# MAGIC
# MAGIC     updated_at TIMESTAMP
# MAGIC
# MAGIC )
# MAGIC
# MAGIC USING DELTA;

# COMMAND ----------

print("Total source claims:", claims_latest_df.count())

print("DQ valid claims:", claims_valid_df.count())

print("DQ rejected claims:", claims_rejected_df.count())

print("Dimension rejected claims:", dimension_rejected_df.count())

print("Final valid claims:", fact_valid_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC 2. Identify which Dimension Lookup failed

# COMMAND ----------

display(
    dimension_rejected_df
    .withColumn(
        "rejection_reason",
        F.explode("_dq_errors")
    )
    .groupBy("rejection_reason")
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 41 – Customer and Agent Dimension Recovery

# COMMAND ----------

# MAGIC %md
# MAGIC Step 41.41.1 – Update target table schema

# COMMAND ----------

for column_name in [
    "customer_sk_lookup_method",
    "agent_sk_lookup_method"
]:

    if column_name not in spark.table(target_table).columns:

        spark.sql(f"""
            ALTER TABLE {target_table}
            ADD COLUMNS ({column_name} STRING)
        """)

print("Target schema updated successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC 41.43 Validate source and target grain

# COMMAND ----------

# MAGIC %md
# MAGIC Step 41.43.1 – Debug validation

# COMMAND ----------

print("Source count:", source_count)
print("Valid count:", fact_claim_df.count())
print("Rejected count:", all_rejected_df.count())

display(
    all_rejected_df
    .select(
        "claim_id",
        "policy_id",
        "customer_id",
        "agent_id",
        "claim_date",
        "customer_sk",
        "agent_sk",
        "_dq_errors"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 41.43.2 – Identify the exact dimension problem

# COMMAND ----------

from pyspark.sql import functions as F

for key, sk, table in [
    (
        "customer_id",
        "customer_sk",
        "insurance_dev.mart.dim_customer"
    ),
    (
        "agent_id",
        "agent_sk",
        "insurance_dev.mart.dim_agent"
    )
]:

    f = claims_policy_df.alias("f")
    d = spark.table(table).alias("d")

    key_match = (
        F.trim(F.col(f"f.{key}").cast("string")) ==
        F.trim(F.col(f"d.{key}").cast("string"))
    )

    historical_match = (
        (
            F.col("f.claim_date").cast("timestamp") >=
            F.col("d.effective_start_date")
        )
        &
        (
            F.col("d.effective_end_date").isNull()
            |
            (
                F.col("f.claim_date").cast("timestamp") <
                F.col("d.effective_end_date")
            )
        )
    )

    missing_keys = f.join(
        d, key_match, "left_anti"
    ).count()

    missing_history = f.join(
        d,
        key_match & historical_match,
        "left_anti"
    ).count()

    print(f"Dimension: {table}")
    print(f"Missing business keys: {missing_keys}")
    print(f"Missing historical matches: {missing_history}")

# COMMAND ----------

validate_unique_key(
    fact_claim_df,
    "claim_id"
)

validate_unique_key(
    fact_claim_df,
    "claim_sk"
)

target_df = spark.table(target_table)

validate_unique_key(target_df, "claim_id")
validate_unique_key(target_df, "claim_sk")

target_count_before = target_df.count()

valid_count = fact_claim_df.count()

rejected_count = all_rejected_df.count()

assert source_count == valid_count + rejected_count

if source_count > 0 and valid_count == 0:

    raise RuntimeError(
        "All claims rejected. Fact publication blocked."
    )

print("Source count:", source_count)
print("Valid count:", valid_count)
print("Rejected count:", rejected_count)
print("Validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC 41.44 Identify new claims

# COMMAND ----------

new_count = fact_claim_df.join(

    target_df.select("claim_id"),

    "claim_id",

    "left_anti"

).count()

# COMMAND ----------

# MAGIC %md
# MAGIC 41.45 Prevent older updates

# COMMAND ----------

stale_df = (

    fact_claim_df.alias("s")

    .join(

        target_df.alias("t"),

        "claim_id",

        "inner"

    )

    .filter(

        F.col("s.source_updated_at") <
        F.col("t.source_updated_at")

    )

)

if stale_df.count() > 0:

    raise RuntimeError(
        "Older claim versions detected"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 41.46 Validate conflicting updates

# COMMAND ----------

conflicting_updates = (

    fact_claim_df.alias("s")

    .join(
        target_df.alias("t"),
        "claim_id",
        "inner"
    )

    .filter(

        (
            F.col("s.source_updated_at") ==
            F.col("t.source_updated_at")
        )

        &

        (
            ~F.col("s.record_hash").eqNullSafe(
                F.col("t.record_hash")
            )
        )

    )

)

if conflicting_updates.count() > 0:

    raise RuntimeError(
        "Same timestamp but different claim content"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 41.47 Create staging view

# COMMAND ----------

fact_claim_df.createOrReplaceTempView(

    "claim_fact_staging"

)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.48 Dynamic Delta MERGE configuration

# COMMAND ----------

update_columns = [

    c for c in fact_claim_df.columns

    if c not in ["claim_sk", "claim_id"]

]

update_expression = ", ".join(

    [f"t.{c} = s.{c}" for c in update_columns]

)

insert_columns = ", ".join(

    fact_claim_df.columns +

    ["created_at", "updated_at"]

)

insert_values = ", ".join(

    [f"s.{c}" for c in fact_claim_df.columns]

    +

    ["current_timestamp()", "current_timestamp()"]

)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.49 Execute Delta MERGE

# COMMAND ----------

spark.sql(f"""

    MERGE INTO {target_table} AS t

    USING claim_fact_staging AS s

    ON t.claim_id = s.claim_id

    WHEN MATCHED

    AND NOT (
        t.record_hash <=> s.record_hash
    )

    AND s.source_updated_at > t.source_updated_at

    THEN UPDATE SET

        {update_expression},

        t.updated_at = current_timestamp()

    WHEN NOT MATCHED

    THEN INSERT ({insert_columns})

    VALUES ({insert_values})

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Part F – Post-load validation
# MAGIC 41.50 Validate target count

# COMMAND ----------

target_final_df = spark.table(target_table)

target_count_after = target_final_df.count()

assert target_count_after == (

    target_count_before + new_count

)

print("Target count validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC 41.51 Validate duplicate claims

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     claim_id,
# MAGIC     COUNT(*) AS total_records
# MAGIC FROM insurance_dev.mart.fact_claim
# MAGIC GROUP BY claim_id
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# MAGIC %md
# MAGIC 41.52 Validate foreign key integrity

# COMMAND ----------

foreign_key_config = [

    ("customer_sk", customer_df, "customer_sk"),

    ("product_sk", product_df, "product_sk"),

    ("agent_sk", agent_df, "agent_sk"),

    ("claim_date_sk", date_df, "date_sk"),

    ("approval_date_sk", date_df, "date_sk"),

    ("settlement_date_sk", date_df, "date_sk")

]

# COMMAND ----------

# MAGIC %md
# MAGIC 41.53 Source-to-target reconciliation

# COMMAND ----------

check_columns = fact_claim_df.columns

target_batch_df = (

    target_final_df

    .join(

        fact_claim_df.select("claim_id"),

        "claim_id",

        "left_semi"

    )

    .select(*check_columns)

)

difference_count = (

    fact_claim_df.exceptAll(
        target_batch_df
    ).count()

    +

    target_batch_df.exceptAll(
        fact_claim_df
    ).count()

)

if difference_count > 0:

    raise RuntimeError(
        "Claim fact reconciliation failed"
    )

print("Source-to-target reconciliation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC 41.54 Financial reconciliation

# COMMAND ----------

def financial_totals(df):

    return df.groupBy("currency").agg(

        F.count("*").alias("claim_count"),

        F.sum("claim_amount")
         .alias("total_claim_amount"),

        F.sum("approved_amount")
         .alias("total_approved_amount"),

        F.sum("settled_amount")
         .alias("total_settled_amount"),

        F.count("settled_amount")
         .alias("known_settlement_count")

    )

# COMMAND ----------

source_totals = financial_totals(
    fact_valid_df
)

target_totals = financial_totals(
    target_batch_df
)

assert source_totals.exceptAll(
    target_totals
).count() == 0

assert target_totals.exceptAll(
    source_totals
).count() == 0

display(target_totals)

# COMMAND ----------

# MAGIC %md
# MAGIC Part G – Business KPI reporting
# MAGIC 41.55 Overall claim performance

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     COUNT(*) AS total_claims,
# MAGIC
# MAGIC     SUM(is_approved) AS approved_claims,
# MAGIC
# MAGIC     SUM(is_rejected) AS rejected_claims,
# MAGIC
# MAGIC     SUM(is_pending) AS pending_claims,
# MAGIC
# MAGIC     SUM(is_settled) AS settled_claims,
# MAGIC
# MAGIC     SUM(is_unknown) AS unknown_claims
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_claim;

# COMMAND ----------

# MAGIC %md
# MAGIC 41.56 Total claim amount analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     currency,
# MAGIC
# MAGIC     SUM(claim_amount) AS total_claim_amount,
# MAGIC
# MAGIC     SUM(approved_amount) AS total_approved_amount,
# MAGIC
# MAGIC     SUM(settled_amount) AS total_settled_amount,
# MAGIC
# MAGIC     COUNT(settled_amount) AS known_settlement_count
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_claim
# MAGIC
# MAGIC GROUP BY currency;

# COMMAND ----------

# MAGIC %md
# MAGIC 41.57 Calculate claim approval rate

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     COUNT(*) AS total_claims,
# MAGIC
# MAGIC     SUM(is_approved) AS approved_claims,
# MAGIC
# MAGIC     ROUND(
# MAGIC
# MAGIC         SUM(is_approved) * 100.0 /
# MAGIC
# MAGIC         NULLIF(COUNT(*), 0),
# MAGIC
# MAGIC         2
# MAGIC
# MAGIC     ) AS approval_rate
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_claim;

# COMMAND ----------

# MAGIC %md
# MAGIC 41.58 Calculate rejection rate

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     ROUND(
# MAGIC
# MAGIC         SUM(is_rejected) * 100.0 /
# MAGIC
# MAGIC         NULLIF(COUNT(*), 0),
# MAGIC
# MAGIC         2
# MAGIC
# MAGIC     ) AS rejection_rate
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_claim;

# COMMAND ----------

# MAGIC %md
# MAGIC 41.59 Average claim settlement duration

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     ROUND(
# MAGIC         AVG(settlement_days),
# MAGIC         2
# MAGIC     ) AS avg_settlement_days,
# MAGIC
# MAGIC     MIN(settlement_days) AS fastest_settlement,
# MAGIC
# MAGIC     MAX(settlement_days) AS slowest_settlement,
# MAGIC
# MAGIC     COUNT(settlement_days) AS measured_claims
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_claim
# MAGIC
# MAGIC WHERE claim_status = 'SETTLED';

# COMMAND ----------

# MAGIC %md
# MAGIC 41.60 Product-wise claim analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     p.product_name,
# MAGIC
# MAGIC     f.currency,
# MAGIC
# MAGIC     COUNT(*) AS total_claims,
# MAGIC
# MAGIC     SUM(f.claim_amount) AS total_claim_amount,
# MAGIC
# MAGIC     SUM(f.approved_amount) AS approved_amount,
# MAGIC
# MAGIC     SUM(f.settled_amount) AS settled_amount,
# MAGIC
# MAGIC     SUM(f.is_rejected) AS rejected_claims
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_claim f
# MAGIC
# MAGIC INNER JOIN insurance_dev.mart.dim_product p
# MAGIC
# MAGIC     ON f.product_sk = p.product_sk
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     p.product_name,
# MAGIC
# MAGIC     f.currency;

# COMMAND ----------

# MAGIC %md
# MAGIC 41.61 Monthly claim analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     d.year,
# MAGIC
# MAGIC     d.month_number,
# MAGIC
# MAGIC     d.month_name,
# MAGIC
# MAGIC     f.currency,
# MAGIC
# MAGIC     COUNT(*) AS total_claims,
# MAGIC
# MAGIC     SUM(f.claim_amount) AS total_claim_amount
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_claim f
# MAGIC
# MAGIC INNER JOIN insurance_dev.mart.dim_date d
# MAGIC
# MAGIC     ON f.claim_date_sk = d.date_sk
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     d.year,
# MAGIC
# MAGIC     d.month_number,
# MAGIC
# MAGIC     d.month_name,
# MAGIC
# MAGIC     f.currency
# MAGIC
# MAGIC ORDER BY
# MAGIC
# MAGIC     d.year,
# MAGIC
# MAGIC     d.month_number;

# COMMAND ----------

# MAGIC %md
# MAGIC 41.62 Region-wise claim analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     c.region,
# MAGIC
# MAGIC     f.currency,
# MAGIC
# MAGIC     COUNT(*) AS total_claims,
# MAGIC
# MAGIC     SUM(f.claim_amount) AS total_claim_amount,
# MAGIC
# MAGIC     SUM(f.is_approved) AS approved_claims,
# MAGIC
# MAGIC     SUM(f.is_rejected) AS rejected_claims
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_claim f
# MAGIC
# MAGIC INNER JOIN insurance_dev.mart.dim_customer c
# MAGIC
# MAGIC     ON f.customer_sk = c.customer_sk
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     c.region,
# MAGIC
# MAGIC     f.currency;

# COMMAND ----------

# MAGIC %md
# MAGIC 41.63 Pending claims analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     f.claim_id,
# MAGIC
# MAGIC     f.policy_id,
# MAGIC
# MAGIC     f.claim_amount,
# MAGIC
# MAGIC     f.currency,
# MAGIC
# MAGIC     d.full_date AS claim_date,
# MAGIC
# MAGIC     DATEDIFF(
# MAGIC         CURRENT_DATE(),
# MAGIC         d.full_date
# MAGIC     ) AS pending_days
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_claim f
# MAGIC
# MAGIC INNER JOIN insurance_dev.mart.dim_date d
# MAGIC
# MAGIC     ON f.claim_date_sk = d.date_sk
# MAGIC
# MAGIC WHERE f.is_pending = 1
# MAGIC
# MAGIC ORDER BY pending_days DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Part H – Audit logging and idempotency
# MAGIC 41.64 Create audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.claim_fact_audit
# MAGIC (
# MAGIC
# MAGIC     run_id STRING,
# MAGIC
# MAGIC     source_count BIGINT,
# MAGIC
# MAGIC     valid_count BIGINT,
# MAGIC
# MAGIC     rejected_count BIGINT,
# MAGIC
# MAGIC     target_count_before BIGINT,
# MAGIC
# MAGIC     inserted_count BIGINT,
# MAGIC
# MAGIC     target_count_after BIGINT,
# MAGIC
# MAGIC     processing_status STRING,
# MAGIC
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC
# MAGIC )
# MAGIC
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC 41.65 Write audit information

# COMMAND ----------

audit_data = [

    (

        run_id,

        source_count,

        valid_count,

        rejected_count,

        target_count_before,

        new_count,

        target_count_after,

        "SUCCESS" if rejected_count == 0
        else "SUCCESS_WITH_REJECTIONS",

        datetime.now(timezone.utc)

    )

]

audit_df = spark.createDataFrame(

    audit_data,

    schema=spark.table(audit_table).schema

)

# COMMAND ----------

(
    audit_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(audit_table)
)

# COMMAND ----------

# MAGIC %md
# MAGIC 41.66 Verify audit records

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.operations.claim_fact_audit
# MAGIC ORDER BY execution_timestamp DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC 41.67 Test idempotency

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY
# MAGIC insurance_dev.mart.fact_claim;