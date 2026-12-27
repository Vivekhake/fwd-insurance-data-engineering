# Databricks notebook source
# MAGIC %md
# MAGIC Step 27.1 – Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime, timezone

import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.2 – Define configurations

# COMMAND ----------

dimension_table = (
    "insurance_dev.mart.dim_customer_late_test"
)

fact_table = (
    "insurance_dev.mart.fact_policy_late_test"
)

audit_table = (
    "insurance_dev.operations.inferred_dimension_audit"
)

run_id = str(uuid.uuid4())

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Create Customer Dimension
# MAGIC Step 27.3 – Create dimension table structure

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.mart.dim_customer_late_test
# MAGIC (
# MAGIC     customer_sk BIGINT
# MAGIC         GENERATED ALWAYS AS IDENTITY
# MAGIC         (START WITH 1001 INCREMENT BY 1),
# MAGIC
# MAGIC     customer_id STRING,
# MAGIC     customer_name STRING,
# MAGIC     region STRING,
# MAGIC     email STRING,
# MAGIC
# MAGIC     is_inferred BOOLEAN,
# MAGIC     is_active BOOLEAN,
# MAGIC
# MAGIC     effective_start_date TIMESTAMP,
# MAGIC     effective_end_date TIMESTAMP,
# MAGIC
# MAGIC     inferred_at TIMESTAMP,
# MAGIC     resolved_at TIMESTAMP,
# MAGIC
# MAGIC     created_at TIMESTAMP,
# MAGIC     updated_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.4 – Insert initial customer records

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.mart.dim_customer_late_test t
# MAGIC
# MAGIC USING
# MAGIC (
# MAGIC     SELECT
# MAGIC         'C101' AS customer_id,
# MAGIC         'Amit' AS customer_name,
# MAGIC         'JURONG' AS region,
# MAGIC         'amit@example.com' AS email
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'C102',
# MAGIC         'Rahul',
# MAGIC         'TAMPINES',
# MAGIC         'rahul@example.com'
# MAGIC ) s
# MAGIC
# MAGIC ON t.customer_id = s.customer_id
# MAGIC AND t.is_active = true
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT
# MAGIC (
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     region,
# MAGIC     email,
# MAGIC     is_inferred,
# MAGIC     is_active,
# MAGIC     effective_start_date,
# MAGIC     created_at,
# MAGIC     updated_at
# MAGIC )
# MAGIC
# MAGIC VALUES
# MAGIC (
# MAGIC     s.customer_id,
# MAGIC     s.customer_name,
# MAGIC     s.region,
# MAGIC     s.email,
# MAGIC     false,
# MAGIC     true,
# MAGIC     TIMESTAMP '2026-12-01 00:00:00',
# MAGIC     current_timestamp(),
# MAGIC     current_timestamp()
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.5 – Verify customer dimension

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     customer_sk,
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     region,
# MAGIC     is_inferred
# MAGIC
# MAGIC FROM insurance_dev.mart.dim_customer_late_test;

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Create incoming policy dataset
# MAGIC Step 27.6 – Prepare policy records

# COMMAND ----------

policy_data = [
    ("P101", "C101", "2026-12-01", 5000),
    ("P102", "C102", "2026-12-01", 7000),
    ("P103", "C103", "2026-12-01", 9000)
]

policy_columns = [
    "policy_id",
    "customer_id",
    "policy_date",
    "annual_premium"
]

policy_df = spark.createDataFrame(
    policy_data,
    policy_columns
)

policy_df = (
    policy_df
    .withColumn(
        "policy_date",
        F.to_date("policy_date")
    )
    .withColumn(
        "annual_premium",
        F.col("annual_premium")
        .cast("decimal(18,2)")
    )
    .withColumn(
        "currency",
        F.lit("SGD")
    )
)

display(policy_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.7 – Validate incoming policy data

# COMMAND ----------

invalid_policy_df = policy_df.filter(

    F.col("policy_id").isNull() |

    (F.trim("policy_id") == "") |

    F.col("customer_id").isNull() |

    (F.trim("customer_id") == "") |

    F.col("policy_date").isNull() |

    F.col("annual_premium").isNull() |

    (F.col("annual_premium") < 0)

)

if invalid_policy_df.limit(1).count() > 0:

    display(invalid_policy_df)

    raise RuntimeError(
        "Invalid policy records detected"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Validate policy uniqueness:

# COMMAND ----------

duplicate_policy_df = (
    policy_df
    .groupBy("policy_id")
    .count()
    .filter(F.col("count") > 1)
)

if duplicate_policy_df.limit(1).count() > 0:

    raise RuntimeError(
        "Duplicate policy IDs detected"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Identify missing dimension records
# MAGIC Step 27.8 – Read active customer dimension

# COMMAND ----------

customer_dim_df = (
    spark.table(dimension_table)
    .filter(F.col("is_active") == True)
)

display(customer_dim_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.9 – Validate active customer uniqueness

# COMMAND ----------

duplicate_customer_df = (
    customer_dim_df
    .groupBy("customer_id")
    .count()
    .filter(F.col("count") > 1)
)

if duplicate_customer_df.limit(1).count() > 0:

    raise RuntimeError(
        "Multiple active dimension records detected"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.10 – Find missing customers using LEFT ANTI JOIN

# COMMAND ----------

missing_customer_df = (

    policy_df

    .select("customer_id")

    .distinct()

    .join(

        customer_dim_df.select("customer_id"),

        on="customer_id",

        how="left_anti"

    )

)

display(missing_customer_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Create Inferred Dimension Member
# MAGIC Step 27.11 – Prepare temporary customer attributes

# COMMAND ----------

inferred_df = (

    missing_customer_df

    .withColumn(
        "customer_name",
        F.lit("UNKNOWN")
    )

    .withColumn(
        "region",
        F.lit("UNKNOWN")
    )

    .withColumn(
        "email",
        F.lit(None).cast("string")
    )

    .withColumn(
        "is_inferred",
        F.lit(True)
    )

    .withColumn(
        "is_active",
        F.lit(True)
    )

)

display(inferred_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.12 – Determine earliest policy date

# COMMAND ----------

customer_first_policy_df = (

    policy_df

    .groupBy("customer_id")

    .agg(

        F.min("policy_date")
        .cast("timestamp")
        .alias("effective_start_date")

    )

)

# COMMAND ----------

# customer_first_policy_df = (

#     policy_df

#     .groupBy("customer_id")

#     .agg(

#         F.min("policy_date")
#         .cast("timestamp")
#         .alias("effective_start_date")

#     )

# )

# COMMAND ----------

inferred_df = (
    inferred_df
    .drop("effective_start_date")
    .join(
        customer_first_policy_df,
        on="customer_id",
        how="left"
    )
)

display(inferred_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.13 – Create staging view

# COMMAND ----------

inferred_df.createOrReplaceTempView(
    "inferred_customer_staging"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.14 – Insert inferred dimension using MERGE

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.mart.dim_customer_late_test t
# MAGIC
# MAGIC USING inferred_customer_staging s
# MAGIC
# MAGIC ON t.customer_id = s.customer_id
# MAGIC AND t.is_active = true
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT
# MAGIC (
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     region,
# MAGIC     email,
# MAGIC     is_inferred,
# MAGIC     is_active,
# MAGIC     effective_start_date,
# MAGIC     inferred_at,
# MAGIC     created_at,
# MAGIC     updated_at
# MAGIC )
# MAGIC
# MAGIC VALUES
# MAGIC (
# MAGIC     s.customer_id,
# MAGIC     s.customer_name,
# MAGIC     s.region,
# MAGIC     s.email,
# MAGIC     true,
# MAGIC     true,
# MAGIC     s.effective_start_date,
# MAGIC     current_timestamp(),
# MAGIC     current_timestamp(),
# MAGIC     current_timestamp()
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.15 – Verify inferred dimension

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     customer_sk,
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     region,
# MAGIC     is_inferred
# MAGIC
# MAGIC FROM insurance_dev.mart.dim_customer_late_test
# MAGIC
# MAGIC ORDER BY customer_sk;

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Implement Fact Table Loading
# MAGIC Step 27.16 – Refresh customer dimension

# COMMAND ----------

customer_lookup_df = (

    spark.table(dimension_table)

    .filter(F.col("is_active") == True)

    .select(

        "customer_id",

        "customer_sk"

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.17 – Perform surrogate key lookup

# COMMAND ----------

fact_df = (

    policy_df

    .join(

        customer_lookup_df,

        on="customer_id",

        how="left"

    )

    .select(

        "policy_id",

        "customer_sk",

        "customer_id",

        "policy_date",

        "annual_premium",

        "currency"

    )

)

display(fact_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.18 – Validate surrogate keys

# COMMAND ----------

invalid_fact_df = fact_df.filter(
    F.col("customer_sk").isNull()
)

if invalid_fact_df.limit(1).count() > 0:

    display(invalid_fact_df)

    raise RuntimeError(
        "Unresolved customer surrogate keys"
    )

print("Surrogate Key Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.19 – Validate record counts

# COMMAND ----------

source_count = policy_df.count()

fact_count = fact_df.count()

if source_count != fact_count:

    raise RuntimeError(
        "Fact record count mismatch"
    )

print("Source Count:", source_count)

print("Fact Count:", fact_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.20 – Create fact table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.mart.fact_policy_late_test
# MAGIC (
# MAGIC     policy_id STRING,
# MAGIC     customer_sk BIGINT,
# MAGIC     customer_id STRING,
# MAGIC     policy_date DATE,
# MAGIC     annual_premium DECIMAL(18,2),
# MAGIC     currency STRING,
# MAGIC     created_at TIMESTAMP,
# MAGIC     updated_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.21 – Load fact table using MERGE

# COMMAND ----------

fact_df.createOrReplaceTempView(
    "policy_fact_staging"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.mart.fact_policy_late_test t
# MAGIC
# MAGIC USING policy_fact_staging s
# MAGIC
# MAGIC ON t.policy_id = s.policy_id
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT
# MAGIC (
# MAGIC     policy_id,
# MAGIC     customer_sk,
# MAGIC     customer_id,
# MAGIC     policy_date,
# MAGIC     annual_premium,
# MAGIC     currency,
# MAGIC     created_at,
# MAGIC     updated_at
# MAGIC )
# MAGIC
# MAGIC VALUES
# MAGIC (
# MAGIC     s.policy_id,
# MAGIC     s.customer_sk,
# MAGIC     s.customer_id,
# MAGIC     s.policy_date,
# MAGIC     s.annual_premium,
# MAGIC     s.currency,
# MAGIC     current_timestamp(),
# MAGIC     current_timestamp()
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.22 – Create incoming customer DataFrame

# COMMAND ----------

customer_data = [
    (
        "C103",
        "Vijay",
        "WOODLANDS",
        "vijay@example.com"
    )
]

customer_columns = [
    "customer_id",
    "customer_name",
    "region",
    "email"
]

incoming_customer_df = spark.createDataFrame(

    customer_data,

    customer_columns

)

display(incoming_customer_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.23 – Validate incoming customer information

# COMMAND ----------

invalid_customer_df = incoming_customer_df.filter(

    F.col("customer_id").isNull() |

    (F.trim("customer_id") == "") |

    F.col("customer_name").isNull() |

    (F.trim("customer_name") == "")

)

if invalid_customer_df.limit(1).count() > 0:

    raise RuntimeError(
        "Invalid customer master data"
    )

# COMMAND ----------

if (
    incoming_customer_df
    .groupBy("customer_id")
    .count()
    .filter(F.col("count") > 1)
    .limit(1)
    .count() > 0
):

    raise RuntimeError(
        "Duplicate incoming customer IDs"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.24 – Identify inferred members to resolve

# COMMAND ----------

pending_inferred_df = (

    spark.table(dimension_table)

    .filter(

        (F.col("is_inferred") == True) &

        (F.col("is_active") == True)

    )

    .join(

        incoming_customer_df.select("customer_id"),

        on="customer_id",

        how="left_semi"

    )

)

display(pending_inferred_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 15. Resolve inferred dimension using Delta MERGE
# MAGIC Step 27.25 – Retrieve original surrogate key

# COMMAND ----------

original_key = (

    spark.table(dimension_table)

    .filter(

        (F.col("customer_id") == "C103") &

        (F.col("is_active") == True)

    )

    .select("customer_sk")

    .first()[0]

)

print("Original Surrogate Key:", original_key)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.26 – Prepare customer staging

# COMMAND ----------

incoming_customer_df.createOrReplaceTempView(
    "late_customer_staging"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.27 – Execute dimension MERGE

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.mart.dim_customer_late_test t
# MAGIC
# MAGIC USING late_customer_staging s
# MAGIC
# MAGIC ON t.customer_id = s.customer_id
# MAGIC AND t.is_active = true
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC AND t.is_inferred = true
# MAGIC
# MAGIC THEN UPDATE SET
# MAGIC
# MAGIC     t.customer_name = s.customer_name,
# MAGIC
# MAGIC     t.region = s.region,
# MAGIC
# MAGIC     t.email = s.email,
# MAGIC
# MAGIC     t.is_inferred = false,
# MAGIC
# MAGIC     t.resolved_at = current_timestamp(),
# MAGIC
# MAGIC     t.updated_at = current_timestamp();

# COMMAND ----------

# MAGIC %md
# MAGIC 17. Post-MERGE validation
# MAGIC Step 27.28 – Verify surrogate key preservation

# COMMAND ----------

updated_key = (

    spark.table(dimension_table)

    .filter(

        (F.col("customer_id") == "C103") &

        (F.col("is_active") == True)

    )

    .select("customer_sk")

    .first()[0]

)

if original_key != updated_key:

    raise RuntimeError(
        "Customer surrogate key changed"
    )

print("Surrogate Key Preservation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.29 – Verify unresolved inferred members

# COMMAND ----------

unresolved_df = (

    spark.table(dimension_table)

    .filter(

        (F.col("is_inferred") == True) &

        (F.col("is_active") == True)

    )

)

display(unresolved_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.30 – Validate fact referential integrity

# COMMAND ----------

stored_fact_df = spark.table(fact_table)

dimension_keys_df = (

    spark.table(dimension_table)

    .select("customer_sk")

    .distinct()

)

orphan_fact_df = (

    stored_fact_df

    .join(

        dimension_keys_df,

        on="customer_sk",

        how="left_anti"

    )

)

if orphan_fact_df.limit(1).count() > 0:

    raise RuntimeError(
        "Orphan fact records detected"
    )

print("Referential Integrity SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.31 – Validate financial reconciliation

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.31 – Validate financial reconciliation

# COMMAND ----------

source_premium_df = (

    policy_df

    .groupBy("currency")

    .agg(

        F.sum("annual_premium")
        .alias("total_premium")

    )

)

target_premium_df = (

    stored_fact_df

    .join(

        policy_df.select("policy_id"),

        on="policy_id",

        how="left_semi"

    )

    .groupBy("currency")

    .agg(

        F.sum("annual_premium")
        .alias("total_premium")

    )

)

if (

    source_premium_df
    .exceptAll(target_premium_df)
    .limit(1).count() > 0

    or

    target_premium_df
    .exceptAll(source_premium_df)
    .limit(1).count() > 0

):

    raise RuntimeError(
        "Premium reconciliation failed"
    )

print("Financial Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 18. Generate final business report
# MAGIC Step 27.32 – Join Fact and Dimension

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     f.policy_id,
# MAGIC
# MAGIC     f.customer_sk,
# MAGIC
# MAGIC     d.customer_id,
# MAGIC
# MAGIC     d.customer_name,
# MAGIC
# MAGIC     d.region,
# MAGIC
# MAGIC     f.annual_premium,
# MAGIC
# MAGIC     f.currency,
# MAGIC
# MAGIC     d.is_inferred
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_policy_late_test f
# MAGIC
# MAGIC INNER JOIN
# MAGIC insurance_dev.mart.dim_customer_late_test d
# MAGIC
# MAGIC ON f.customer_sk = d.customer_sk;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.33 – Generate region-wise premium report

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     d.region,
# MAGIC
# MAGIC     f.currency,
# MAGIC
# MAGIC     COUNT(*) AS total_policies,
# MAGIC
# MAGIC     SUM(f.annual_premium) AS total_premium
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_policy_late_test f
# MAGIC
# MAGIC INNER JOIN
# MAGIC insurance_dev.mart.dim_customer_late_test d
# MAGIC
# MAGIC ON f.customer_sk = d.customer_sk
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     d.region,
# MAGIC
# MAGIC     f.currency;

# COMMAND ----------

# MAGIC %md
# MAGIC 19. Audit management
# MAGIC Step 27.34 – Create audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.inferred_dimension_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC     dimension_name STRING,
# MAGIC     source_fact_count BIGINT,
# MAGIC     target_fact_count BIGINT,
# MAGIC     total_inferred_members BIGINT,
# MAGIC     total_resolved_members BIGINT,
# MAGIC     pending_inferred_members BIGINT,
# MAGIC     orphan_fact_count BIGINT,
# MAGIC     processing_status STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.35 – Calculate audit metrics

# COMMAND ----------

final_dimension_df = spark.table(
    dimension_table
)

total_inferred = (

    final_dimension_df

    .filter(
        F.col("inferred_at").isNotNull()
    )

    .count()

)

total_resolved = (

    final_dimension_df

    .filter(
        F.col("resolved_at").isNotNull()
    )

    .count()

)

pending_inferred = (

    final_dimension_df

    .filter(

        (F.col("is_inferred") == True) &

        (F.col("is_active") == True)

    )

    .count()

)

orphan_count = orphan_fact_df.count()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 27.36 – Store audit information

# COMMAND ----------

audit_data = [

    (

        run_id,

        "dim_customer_late_test",

        source_count,

        fact_count,

        total_inferred,

        total_resolved,

        pending_inferred,

        orphan_count,

        "SUCCESS",

        datetime.now(timezone.utc)

    )

]

audit_df = spark.createDataFrame(

    audit_data,

    schema=spark.table(audit_table).schema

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
# MAGIC

# COMMAND ----------

inferred_monitoring_df = (

    spark.table(dimension_table)

    .filter(

        (F.col("is_inferred") == True) &

        (F.col("is_active") == True)

    )

    .withColumn(

        "pending_days",

        F.datediff(

            F.current_date(),

            F.to_date("inferred_at")

        )

    )

    .withColumn(

        "resolution_priority",

        F.when(

            F.col("pending_days") > 7,

            "CRITICAL"

        )

        .when(

            F.col("pending_days") > 3,

            "HIGH"

        )

        .otherwise("NORMAL")

    )

)

display(inferred_monitoring_df)