# Databricks notebook source
# MAGIC %md
# MAGIC 39.8 Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timezone
import uuid

run_id = str(uuid.uuid4())

# COMMAND ----------

# MAGIC %md
# MAGIC 39.9 Define source and target configurations

# COMMAND ----------

source_table = "insurance_dev.silver.policy_transformed"

customer_table = "insurance_dev.mart.dim_customer"

product_table = "insurance_dev.mart.dim_product"

agent_table = "insurance_dev.mart.dim_agent"

date_table = "insurance_dev.mart.dim_date"

target_table = "insurance_dev.mart.fact_policy"

quarantine_table = (
    "insurance_dev.quarantine.policy_fact_rejected"
)

audit_table = (
    "insurance_dev.operations.policy_fact_audit"
)

# COMMAND ----------

# MAGIC %md
# MAGIC 39.10 Validate source and dimension availability

# COMMAND ----------

required_tables = [

    source_table,
    customer_table,
    product_table,
    agent_table,
    date_table

]

for table_name in required_tables:

    if not spark.catalog.tableExists(table_name):

        raise RuntimeError(
            f"Required table missing: {table_name}"
        )

    print(f"Available: {table_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC 39.11 Read source and dimension tables

# COMMAND ----------

policy_df = spark.table(source_table)

customer_df = spark.table(customer_table)

product_df = spark.table(product_table)

agent_df = spark.table(agent_table)

date_df = spark.table(date_table)

# COMMAND ----------

policy_df.printSchema()

display(policy_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Check record counts:

# COMMAND ----------

for name in required_tables:

    print(name, spark.table(name).count())

# COMMAND ----------

# MAGIC %md
# MAGIC 39.12 Validate mandatory source columns

# COMMAND ----------

required_columns = [

    "policy_id",
    "customer_id",
    "product_id",
    "agent_id",
    "start_date",
    "maturity_date",
    "monthly_premium",
    "annual_premium",
    "currency",
    "business_policy_status",
    "remaining_maturity_days",
    "policy_age_days",
    "updated_at",
    "_ingestion_timestamp",
    "_reporting_date"

]

missing_columns = [

    c for c in required_columns

    if c not in policy_df.columns

]

if missing_columns:

    raise RuntimeError(
        f"Missing columns: {missing_columns}"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 39.13 Validate mandatory policy keys

# COMMAND ----------

invalid_policy_keys = policy_df.filter(

    F.col("policy_id").isNull()

    |

    (F.trim("policy_id") == "")

)

if invalid_policy_keys.count() > 0:

    display(invalid_policy_keys)

    raise RuntimeError(
        "Invalid policy business keys"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 39.14 Identify duplicate policy records

# COMMAND ----------

duplicate_policy_df = (

    policy_df

    .groupBy("policy_id")

    .count()

    .filter(F.col("count") > 1)

)

display(duplicate_policy_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 39.15 Select the latest policy record

# COMMAND ----------

policy_df = policy_df.distinct()

conflicting_records = (

    policy_df

    .groupBy(
        "policy_id",
        "updated_at",
        "_ingestion_timestamp"
    )

    .count()

    .filter(F.col("count") > 1)

)

if conflicting_records.count() > 0:

    raise RuntimeError(
        "Conflicting policy records with identical ordering timestamps"
    )

# COMMAND ----------

policy_window = (

    Window.partitionBy("policy_id")

    .orderBy(

        F.col("updated_at").desc_nulls_last(),

        F.col("_ingestion_timestamp").desc_nulls_last()

    )

)

policy_latest_df = (

    policy_df

    .withColumn(
        "rn",
        F.row_number().over(policy_window)
    )

    .filter(F.col("rn") == 1)

    .drop("rn")

)

# COMMAND ----------

# MAGIC %md
# MAGIC 39.16 Validate the fact grain

# COMMAND ----------

def validate_grain(df, key):

    invalid_keys = df.filter(

        F.col(key).isNull()

        |

        (F.trim(F.col(key).cast("string")) == "")

    ).count()

    duplicates = (

        df.groupBy(key)

        .count()

        .filter(F.col("count") > 1)

        .count()

    )

    if invalid_keys > 0 or duplicates > 0:

        raise RuntimeError(
            f"Grain validation failed for {key}"
        )

    print(f"Grain validation successful: {key}")

# COMMAND ----------

validate_grain(
    policy_latest_df,
    "policy_id"
)

source_count = policy_latest_df.count()

print("Unique policies:", source_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Part A – Dimension surrogate key lookups

# COMMAND ----------

# MAGIC %md
# MAGIC 39.19 Create a reusable historical lookup function

# COMMAND ----------

def historical_dimension_lookup(

    fact_df,
    dimension_df,
    business_key,
    surrogate_key,
    event_date

):

    dimension_lookup = dimension_df.select(

        business_key,
        surrogate_key,
        "effective_start_date",
        "effective_end_date"

    )

    f = fact_df.alias("f")

    d = dimension_lookup.alias("d")

    condition = (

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
            (
                F.col(f"f.{event_date}").cast("timestamp") <
                F.col("d.effective_end_date")
            )

            |

            F.col("d.effective_end_date").isNull()
        )

    )

    result_df = (

        f.join(d, condition, "left")

        .select(

            "f.*",

            F.col(f"d.{surrogate_key}")
             .alias(surrogate_key)

        )

    )

    return result_df

# COMMAND ----------

# MAGIC %md
# MAGIC 39.20 Perform Customer Dimension lookup

# COMMAND ----------

policy_customer_df = historical_dimension_lookup(

    fact_df=policy_latest_df,

    dimension_df=customer_df,

    business_key="customer_id",

    surrogate_key="customer_sk",

    event_date="start_date"

)

# COMMAND ----------

display(

    policy_customer_df.select(

        "policy_id",
        "customer_id",
        "customer_sk",
        "start_date"

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate join count:

# COMMAND ----------

assert policy_customer_df.count() == source_count

validate_grain(
    policy_customer_df,
    "policy_id"
)

# COMMAND ----------

# MAGIC %md
# MAGIC 39.21 Perform Product Dimension lookup
# MAGIC Product Dimension uses SCD Type 1, so we do not require historical date conditions.

# COMMAND ----------

product_lookup = product_df.select(

    "product_id",

    "product_sk"

)

validate_grain(
    product_lookup,
    "product_id"
)

# COMMAND ----------

policy_product_df = (

    policy_customer_df

    .join(

        F.broadcast(product_lookup),

        "product_id",

        "left"

    )

)

# COMMAND ----------

assert policy_product_df.count() == source_count

# COMMAND ----------

# MAGIC %md
# MAGIC 39.22 Perform Agent Dimension lookup

# COMMAND ----------

policy_agent_df = historical_dimension_lookup(

    fact_df=policy_product_df,

    dimension_df=agent_df,

    business_key="agent_id",

    surrogate_key="agent_sk",

    event_date="start_date"

)

# COMMAND ----------

assert policy_agent_df.count() == source_count

validate_grain(
    policy_agent_df,
    "policy_id"
)

# COMMAND ----------

# MAGIC %md
# MAGIC 39.23 Perform Date Dimension lookup

# COMMAND ----------

validate_grain(date_df, "full_date")

start_date_lookup = date_df.select(

    F.col("full_date").alias("start_date"),

    F.col("date_sk").alias("start_date_sk")

)

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare the maturity date role:

# COMMAND ----------

maturity_date_lookup = date_df.select(

    F.col("full_date").alias("maturity_date"),

    F.col("date_sk").alias("maturity_date_sk")

)

# COMMAND ----------

# MAGIC %md
# MAGIC Perform both joins:

# COMMAND ----------

policy_enriched_df = (

    policy_agent_df

    .join(

        F.broadcast(start_date_lookup),

        "start_date",

        "left"

    )

    .join(

        F.broadcast(maturity_date_lookup),

        "maturity_date",

        "left"

    )

)

# COMMAND ----------

assert policy_enriched_df.count() == source_count

validate_grain(
    policy_enriched_df,
    "policy_id"
)

# COMMAND ----------

# MAGIC %md
# MAGIC 39.24 Verify all surrogate keys

# COMMAND ----------

display(

    policy_enriched_df.select(

        "policy_id",

        "customer_id",
        "customer_sk",

        "product_id",
        "product_sk",

        "agent_id",
        "agent_sk",

        "start_date_sk",
        "maturity_date_sk"

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Part B – Missing dimension handling

# COMMAND ----------

# MAGIC %md
# MAGIC 39.26 Generate rejection reasons

# COMMAND ----------

policy_validated_df = policy_enriched_df.withColumn(

    "_rejection_reasons",

    F.array(

        F.when(
            F.col("customer_sk").isNull(),
            F.lit("CUSTOMER_DIMENSION_NOT_FOUND")
        ),

        F.when(
            F.col("product_sk").isNull(),
            F.lit("PRODUCT_DIMENSION_NOT_FOUND")
        ),

        F.when(
            F.col("agent_sk").isNull(),
            F.lit("AGENT_DIMENSION_NOT_FOUND")
        ),

        F.when(
            F.col("start_date_sk").isNull(),
            F.lit("START_DATE_NOT_FOUND")
        ),

        F.when(
            F.col("maturity_date_sk").isNull(),
            F.lit("MATURITY_DATE_NOT_FOUND")
        )

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Remove NULL elements:

# COMMAND ----------

policy_validated_df = policy_validated_df.withColumn(

    "_rejection_reasons",

    F.expr(
        "filter(_rejection_reasons, x -> x IS NOT NULL)"
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 39.27 Separate valid and invalid records

# COMMAND ----------

valid_policy_df = policy_validated_df.filter(

    F.size("_rejection_reasons") == 0

)

# COMMAND ----------

rejected_policy_df = policy_validated_df.filter(

    F.size("_rejection_reasons") > 0

)

# COMMAND ----------

valid_count = valid_policy_df.count()

rejected_count = rejected_policy_df.count()

assert source_count == valid_count + rejected_count

print("Source:", source_count)

print("Valid:", valid_count)

print("Rejected:", rejected_count)

# COMMAND ----------

# MAGIC %md
# MAGIC 39.28 Write rejected records into Quarantine

# COMMAND ----------

quarantine_df = (

    rejected_policy_df

    .withColumn(
        "_quarantine_status",
        F.lit("PENDING")
    )

    .withColumn(
        "_quarantine_timestamp",
        F.current_timestamp()
    )

    .withColumn(
        "_run_id",
        F.lit(run_id)
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 39.28 Write rejected records into Quarantine

# COMMAND ----------

quarantine_df = (

    rejected_policy_df

    .withColumn(
        "_quarantine_status",
        F.lit("PENDING")
    )

    .withColumn(
        "_quarantine_timestamp",
        F.current_timestamp()
    )

    .withColumn(
        "_run_id",
        F.lit(run_id)
    )

)

# COMMAND ----------

(
    quarantine_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(quarantine_table)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify:

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     policy_id,
# MAGIC     customer_id,
# MAGIC     agent_id,
# MAGIC     start_date,
# MAGIC     _rejection_reasons
# MAGIC FROM insurance_dev.quarantine.policy_fact_rejected;

# COMMAND ----------

# MAGIC %md
# MAGIC Part C – Fact Table creation
# MAGIC 39.29 Create Policy Fact Table

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.mart.fact_policy
# MAGIC (
# MAGIC
# MAGIC     policy_sk STRING NOT NULL,
# MAGIC
# MAGIC     policy_id STRING NOT NULL,
# MAGIC
# MAGIC     customer_sk STRING NOT NULL,
# MAGIC
# MAGIC     product_sk STRING NOT NULL,
# MAGIC
# MAGIC     agent_sk STRING NOT NULL,
# MAGIC
# MAGIC     start_date_sk INT NOT NULL,
# MAGIC
# MAGIC     maturity_date_sk INT NOT NULL,
# MAGIC
# MAGIC     monthly_premium DECIMAL(18,2),
# MAGIC
# MAGIC     annual_premium DECIMAL(20,2),
# MAGIC
# MAGIC     remaining_maturity_days INT,
# MAGIC
# MAGIC     policy_age_days INT,
# MAGIC
# MAGIC     currency STRING,
# MAGIC
# MAGIC     business_policy_status STRING,
# MAGIC
# MAGIC     source_updated_at TIMESTAMP,
# MAGIC
# MAGIC     reporting_date DATE,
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

# MAGIC %md
# MAGIC 39.30 Generate Policy surrogate key

# COMMAND ----------

fact_policy_df = valid_policy_df.withColumn(

    "policy_sk",

    F.sha2(

        F.concat(

            F.lit("POLICY|"),

            F.col("policy_id")

        ),

        256

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 39.31 Prepare final fact columns

# COMMAND ----------

fact_policy_df = fact_policy_df.select(

    "policy_sk",

    "policy_id",

    "customer_sk",

    "product_sk",

    "agent_sk",

    "start_date_sk",

    "maturity_date_sk",

    F.col("monthly_premium")
     .cast("decimal(18,2)")
     .alias("monthly_premium"),

    F.col("annual_premium")
     .cast("decimal(20,2)")
     .alias("annual_premium"),

    "remaining_maturity_days",

    "policy_age_days",

    "currency",

    "business_policy_status",

    F.col("updated_at")
     .alias("source_updated_at"),

    F.col("_reporting_date")
     .alias("reporting_date")

)

# COMMAND ----------

# MAGIC %md
# MAGIC 39.32 Validate financial measures

# COMMAND ----------

invalid_measures = fact_policy_df.filter(

    F.col("monthly_premium").isNull()

    |

    F.col("annual_premium").isNull()

    |

    (F.col("monthly_premium") < 0)

    |

    (F.col("annual_premium") < 0)

    |

    F.col("currency").isNull()

    |

    (F.trim("currency") == "")

    |

    F.col("source_updated_at").isNull()

    |

    F.col("reporting_date").isNull()

    |

    (
        F.col("annual_premium") !=
        F.col("monthly_premium") * 12
    )

)

# COMMAND ----------

if invalid_measures.count() > 0:

    display(invalid_measures)

    raise RuntimeError(
        "Invalid financial measures or source metadata"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 39.33 Generate record hash

# COMMAND ----------

tracked_columns = [

    "customer_sk",
    "product_sk",
    "agent_sk",
    "start_date_sk",
    "maturity_date_sk",
    "monthly_premium",
    "annual_premium",
    "remaining_maturity_days",
    "policy_age_days",
    "currency",
    "business_policy_status",
    "source_updated_at",
    "reporting_date"

]

# COMMAND ----------

fact_policy_df = fact_policy_df.withColumn(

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
# MAGIC 39.34 Perform financial reconciliation

# COMMAND ----------

def calculate_financial_totals(df):

    return (

        df.groupBy("currency")

        .agg(

            F.count("*").alias("total_policies"),

            F.sum("monthly_premium")
             .alias("total_monthly_premium"),

            F.sum("annual_premium")
             .alias("total_annual_premium")

        )

    )

# COMMAND ----------

source_totals = calculate_financial_totals(
    valid_policy_df
)

fact_totals = calculate_financial_totals(
    fact_policy_df
)

# COMMAND ----------

difference_count = (

    source_totals.exceptAll(fact_totals).count()

    +

    fact_totals.exceptAll(source_totals).count()

)

if difference_count > 0:

    raise RuntimeError(
        "Financial reconciliation failed"
    )

print("Financial reconciliation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Part D – Delta MERGE implementation
# MAGIC 39.35 Understand incremental processing

# COMMAND ----------

# MAGIC %md
# MAGIC 39.36 Validate existing target

# COMMAND ----------

target_df = spark.table(target_table)

validate_grain(
    target_df,
    "policy_id"
)

validate_grain(
    target_df,
    "policy_sk"
)

target_count_before = target_df.count()

# COMMAND ----------

# MAGIC %md
# MAGIC Identify new policies:

# COMMAND ----------

new_count = (

    fact_policy_df

    .join(

        target_df.select("policy_id"),

        "policy_id",

        "left_anti"

    )

    .count()

)

print("New policies:", new_count)

# COMMAND ----------

# MAGIC %md
# MAGIC 39.37 Validate stale source records

# COMMAND ----------

comparison_df = (

    fact_policy_df.alias("s")

    .join(

        target_df.alias("t"),

        F.col("s.policy_id") ==
        F.col("t.policy_id"),

        "inner"

    )

)

# COMMAND ----------

stale_records = comparison_df.filter(

    (
        F.col("s.source_updated_at") <
        F.col("t.source_updated_at")
    )

    |

    (
        F.col("s.reporting_date") <
        F.col("t.reporting_date")
    )

)

if stale_records.count() > 0:

    raise RuntimeError(
        "Stale policy records detected"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 39.38 Create staging view

# COMMAND ----------

validate_grain(
    fact_policy_df,
    "policy_id"
)

fact_policy_df.createOrReplaceTempView(

    "policy_fact_staging"

)

# COMMAND ----------

# MAGIC %md
# MAGIC 39.39 Execute Delta MERGE

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO insurance_dev.mart.fact_policy AS t
# MAGIC
# MAGIC USING policy_fact_staging AS s
# MAGIC
# MAGIC ON t.policy_id = s.policy_id
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC
# MAGIC AND NOT (t.record_hash <=> s.record_hash)
# MAGIC
# MAGIC AND s.source_updated_at >= t.source_updated_at
# MAGIC
# MAGIC AND s.reporting_date >= t.reporting_date
# MAGIC
# MAGIC THEN UPDATE SET
# MAGIC
# MAGIC     t.customer_sk = s.customer_sk,
# MAGIC
# MAGIC     t.product_sk = s.product_sk,
# MAGIC
# MAGIC     t.agent_sk = s.agent_sk,
# MAGIC
# MAGIC     t.start_date_sk = s.start_date_sk,
# MAGIC
# MAGIC     t.maturity_date_sk = s.maturity_date_sk,
# MAGIC
# MAGIC     t.monthly_premium = s.monthly_premium,
# MAGIC
# MAGIC     t.annual_premium = s.annual_premium,
# MAGIC
# MAGIC     t.remaining_maturity_days =
# MAGIC         s.remaining_maturity_days,
# MAGIC
# MAGIC     t.policy_age_days = s.policy_age_days,
# MAGIC
# MAGIC     t.currency = s.currency,
# MAGIC
# MAGIC     t.business_policy_status =
# MAGIC         s.business_policy_status,
# MAGIC
# MAGIC     t.source_updated_at = s.source_updated_at,
# MAGIC
# MAGIC     t.reporting_date = s.reporting_date,
# MAGIC
# MAGIC     t.record_hash = s.record_hash,
# MAGIC
# MAGIC     t.updated_at = current_timestamp()
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC
# MAGIC THEN INSERT (
# MAGIC
# MAGIC     policy_sk,
# MAGIC     policy_id,
# MAGIC     customer_sk,
# MAGIC     product_sk,
# MAGIC     agent_sk,
# MAGIC     start_date_sk,
# MAGIC     maturity_date_sk,
# MAGIC     monthly_premium,
# MAGIC     annual_premium,
# MAGIC     remaining_maturity_days,
# MAGIC     policy_age_days,
# MAGIC     currency,
# MAGIC     business_policy_status,
# MAGIC     source_updated_at,
# MAGIC     reporting_date,
# MAGIC     record_hash,
# MAGIC     created_at,
# MAGIC     updated_at
# MAGIC
# MAGIC )
# MAGIC
# MAGIC VALUES (
# MAGIC
# MAGIC     s.policy_sk,
# MAGIC     s.policy_id,
# MAGIC     s.customer_sk,
# MAGIC     s.product_sk,
# MAGIC     s.agent_sk,
# MAGIC     s.start_date_sk,
# MAGIC     s.maturity_date_sk,
# MAGIC     s.monthly_premium,
# MAGIC     s.annual_premium,
# MAGIC     s.remaining_maturity_days,
# MAGIC     s.policy_age_days,
# MAGIC     s.currency,
# MAGIC     s.business_policy_status,
# MAGIC     s.source_updated_at,
# MAGIC     s.reporting_date,
# MAGIC     s.record_hash,
# MAGIC     current_timestamp(),
# MAGIC     current_timestamp()
# MAGIC
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC Part E – Post-load validation
# MAGIC 39.40 Validate final target count

# COMMAND ----------

target_final_df = spark.table(target_table)

target_count_after = target_final_df.count()

expected_target_count = (

    target_count_before + new_count

)

assert target_count_after == expected_target_count

print("Target count validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC 39.41 Validate duplicate policy records

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     policy_id,
# MAGIC
# MAGIC     COUNT(*) AS total_records
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_policy
# MAGIC
# MAGIC GROUP BY policy_id
# MAGIC
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# MAGIC %md
# MAGIC 39.42 Validate foreign key integrity
# MAGIC Create a reusable function:

# COMMAND ----------

def validate_foreign_key(

    fact_df,

    dimension_df,

    fact_key,

    dimension_key

):

    dimension_keys = (

        dimension_df

        .select(

            F.col(dimension_key).alias(fact_key)

        )

        .distinct()

    )

    invalid_df = fact_df.join(

        dimension_keys,

        fact_key,

        "left_anti"

    )

    if invalid_df.count() > 0:

        display(invalid_df)

        raise RuntimeError(

            f"Foreign key validation failed: {fact_key}"

        )

    print(f"Foreign key validated: {fact_key}")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute for all dimensions:

# COMMAND ----------

validate_foreign_key(

    target_final_df,
    customer_df,
    "customer_sk",
    "customer_sk"

)

validate_foreign_key(

    target_final_df,
    product_df,
    "product_sk",
    "product_sk"

)

validate_foreign_key(

    target_final_df,
    agent_df,
    "agent_sk",
    "agent_sk"

)

validate_foreign_key(

    target_final_df,
    date_df,
    "start_date_sk",
    "date_sk"

)

validate_foreign_key(

    target_final_df,
    date_df,
    "maturity_date_sk",
    "date_sk"

)

# COMMAND ----------

# MAGIC %md
# MAGIC 39.43 Reconcile incoming records against the target

# COMMAND ----------

check_columns = fact_policy_df.columns

target_batch_df = (

    target_final_df

    .join(

        fact_policy_df.select("policy_id"),

        "policy_id",

        "left_semi"

    )

    .select(*check_columns)

)

# COMMAND ----------

differences = (

    fact_policy_df.select(*check_columns)

    .exceptAll(target_batch_df)

    .count()

    +

    target_batch_df

    .exceptAll(
        fact_policy_df.select(*check_columns)
    )

    .count()

)

if differences > 0:

    raise RuntimeError(
        "Fact table reconciliation failed"
    )

print("Fact table reconciliation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Part F – Business reporting
# MAGIC 39.44 Region-wise policy sales

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     c.region,
# MAGIC
# MAGIC     f.currency,
# MAGIC
# MAGIC     COUNT(*) AS total_policies,
# MAGIC
# MAGIC     SUM(f.annual_premium) AS total_annual_premium
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_policy f
# MAGIC
# MAGIC INNER JOIN insurance_dev.mart.dim_customer c
# MAGIC
# MAGIC     ON f.customer_sk = c.customer_sk
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     c.region,
# MAGIC
# MAGIC     f.currency
# MAGIC
# MAGIC ORDER BY total_annual_premium DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC 39.45 Product-wise policy performance

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     p.product_name,
# MAGIC
# MAGIC     f.currency,
# MAGIC
# MAGIC     COUNT(*) AS total_policies,
# MAGIC
# MAGIC     SUM(f.annual_premium) AS annual_premium,
# MAGIC
# MAGIC     AVG(f.annual_premium) AS avg_annual_premium
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_policy f
# MAGIC
# MAGIC INNER JOIN insurance_dev.mart.dim_product p
# MAGIC
# MAGIC     ON f.product_sk = p.product_sk
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     p.product_name,
# MAGIC
# MAGIC     f.currency
# MAGIC
# MAGIC ORDER BY annual_premium DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC 39.46 Historical agent branch performance

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     a.agent_id,
# MAGIC
# MAGIC     a.agent_name,
# MAGIC
# MAGIC     a.branch,
# MAGIC
# MAGIC     f.currency,
# MAGIC
# MAGIC     COUNT(*) AS total_policies,
# MAGIC
# MAGIC     SUM(f.annual_premium) AS annual_premium
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_policy f
# MAGIC
# MAGIC INNER JOIN insurance_dev.mart.dim_agent a
# MAGIC
# MAGIC     ON f.agent_sk = a.agent_sk
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     a.agent_id,
# MAGIC
# MAGIC     a.agent_name,
# MAGIC
# MAGIC     a.branch,
# MAGIC
# MAGIC     f.currency;

# COMMAND ----------

# MAGIC %md
# MAGIC 39.47 Month-wise policy sales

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
# MAGIC     COUNT(*) AS total_policies,
# MAGIC
# MAGIC     SUM(f.annual_premium) AS annual_premium
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_policy f
# MAGIC
# MAGIC INNER JOIN insurance_dev.mart.dim_date d
# MAGIC
# MAGIC     ON f.start_date_sk = d.date_sk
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
# MAGIC 39.48 Policy status analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     business_policy_status,
# MAGIC
# MAGIC     currency,
# MAGIC
# MAGIC     COUNT(*) AS total_policies,
# MAGIC
# MAGIC     SUM(annual_premium) AS annual_premium
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_policy
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     business_policy_status,
# MAGIC
# MAGIC     currency;

# COMMAND ----------

# MAGIC %md
# MAGIC Part G – Audit and monitoring
# MAGIC 39.49 Create Fact Table audit

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.policy_fact_audit
# MAGIC (
# MAGIC
# MAGIC     run_id STRING,
# MAGIC
# MAGIC     source_table STRING,
# MAGIC
# MAGIC     target_table STRING,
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
# MAGIC 39.50 Write audit records

# COMMAND ----------

audit_data = [

    (

        run_id,

        source_table,

        target_table,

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
# MAGIC 39.51 Verify audit output

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.policy_fact_audit
# MAGIC
# MAGIC ORDER BY execution_timestamp DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC 39.52 Test idempotency

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY insurance_dev.mart.fact_policy;