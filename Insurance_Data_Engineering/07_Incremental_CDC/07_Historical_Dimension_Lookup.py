# Databricks notebook source
# MAGIC %md
# MAGIC Step 28.1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timezone

import uuid

run_id = str(uuid.uuid4())

# COMMAND ----------

# MAGIC %md
# MAGIC Step 28.2 – Define configurations

# COMMAND ----------

dimension_table = (
    "insurance_dev.mart.dim_customer_temporal_test"
)

fact_table = (
    "insurance_dev.mart.fact_policy_temporal_test"
)

quarantine_table = (
    "insurance_dev.quarantine.policy_temporal_rejected"
)

audit_table = (
    "insurance_dev.operations.temporal_lookup_audit"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 28.3 – Create historical customer data

# COMMAND ----------

customer_data = [
    (1001, "C101", "JURONG",
     "2025-01-01", "2025-06-01", False),

    (1002, "C101", "TAMPINES",
     "2025-06-01", "2025-12-01", False),

    (1003, "C101", "WOODLANDS",
     "2025-12-01", None, True)
]

customer_columns = [
    "customer_sk",
    "customer_id",
    "region",
    "effective_start_date",
    "effective_end_date",
    "is_active"
]

customer_df = spark.createDataFrame(
    customer_data,
    customer_columns
)

customer_df = (
    customer_df
    .withColumn(
        "effective_start_date",
        F.to_date("effective_start_date")
    )
    .withColumn(
        "effective_end_date",
        F.to_date("effective_end_date")
    )
)

display(customer_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 28.4 – Store historical dimension

# COMMAND ----------

if not spark.catalog.tableExists(dimension_table):

    (
        customer_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(dimension_table)
    )

dim_df = spark.table(dimension_table)

display(dim_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Validate SCD Type 2 dimension
# MAGIC Step 28.5 – Validate effective dates

# COMMAND ----------

invalid_dimension_df = dim_df.filter(

    F.col("customer_sk").isNull() |

    F.col("customer_id").isNull() |

    (F.trim("customer_id") == "") |

    F.col("effective_start_date").isNull() |

    F.col("is_active").isNull() |

    (
        F.col("effective_end_date").isNotNull() &
        (
            F.col("effective_end_date") <=
            F.col("effective_start_date")
        )
    ) |

    (
        F.col("is_active") &
        F.col("effective_end_date").isNotNull()
    ) |

    (
        (~F.col("is_active")) &
        F.col("effective_end_date").isNull()
    )
)

if invalid_dimension_df.limit(1).count() > 0:

    display(invalid_dimension_df)

    raise RuntimeError(
        "Invalid dimension effective dates"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 28.6 – Validate surrogate key uniqueness

# COMMAND ----------

duplicate_sk_df = (
    dim_df
    .groupBy("customer_sk")
    .count()
    .filter(F.col("count") > 1)
)

if duplicate_sk_df.limit(1).count() > 0:

    raise RuntimeError(
        "Duplicate surrogate keys found"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 28.7 – Check overlapping historical dates

# COMMAND ----------

window_spec = (
    Window
    .partitionBy("customer_id")
    .orderBy("effective_start_date", "customer_sk")
)

history_df = dim_df.withColumn(

    "next_start_date",

    F.lead("effective_start_date")
    .over(window_spec)
)

# COMMAND ----------

overlap_df = history_df.filter(

    F.col("next_start_date").isNotNull() &

    (
        F.col("effective_end_date").isNull() |

        (
            F.col("effective_end_date") >
            F.col("next_start_date")
        )
    )
)

if overlap_df.limit(1).count() > 0:

    display(overlap_df)

    raise RuntimeError(
        "Overlapping SCD Type 2 versions"
    )

print("Historical Dimension Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Create incoming policy records
# MAGIC Step 28.8 – Prepare source data

# COMMAND ----------

policy_data = [
    ("P101", "C101", "2025-03-15", 5000),
    ("P102", "C101", "2025-08-20", 7000),
    ("P103", "C101", "2025-12-10", 9000)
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
    .withColumn("currency", F.lit("SGD"))
)

display(policy_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 28.9 – Validate policy records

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

    raise RuntimeError("Invalid policy data")

# COMMAND ----------

if (
    policy_df.groupBy("policy_id")
    .count()
    .filter(F.col("count") > 1)
    .limit(1).count() > 0
):

    raise RuntimeError("Duplicate policy IDs")

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Implement Temporal Join
# MAGIC Step 28.10 – Create reusable function

# COMMAND ----------

def historical_dimension_lookup(fact_df, dim_df):

    f = fact_df.alias("f")
    d = dim_df.alias("d")

    join_condition = (

        (
            F.col("f.customer_id") ==
            F.col("d.customer_id")
        )

        &

        (
            F.col("f.policy_date") >=
            F.col("d.effective_start_date")
        )

        &

        (
            (
                F.col("f.policy_date") <
                F.col("d.effective_end_date")
            )

            |

            F.col("d.effective_end_date").isNull()
        )
    )

    return (
        f.join(
            d,
            join_condition,
            "left"
        )
        .select(
            "f.*",
            F.col("d.customer_sk"),
            F.col("d.region").alias("customer_region")
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 28.11 – Execute historical lookup

# COMMAND ----------

mapped_df = historical_dimension_lookup(
    policy_df,
    dim_df
)

display(mapped_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 28.12 – Alternative SQL implementation

# COMMAND ----------

policy_df.createOrReplaceTempView(
    "historical_policy_source"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     f.policy_id,
# MAGIC     f.customer_id,
# MAGIC     f.policy_date,
# MAGIC     d.customer_sk,
# MAGIC     d.region,
# MAGIC     f.annual_premium
# MAGIC
# MAGIC FROM historical_policy_source f
# MAGIC
# MAGIC LEFT JOIN
# MAGIC insurance_dev.mart.dim_customer_temporal_test d
# MAGIC
# MAGIC ON f.customer_id = d.customer_id
# MAGIC
# MAGIC AND f.policy_date >= d.effective_start_date
# MAGIC
# MAGIC AND
# MAGIC (
# MAGIC     f.policy_date < d.effective_end_date
# MAGIC
# MAGIC     OR d.effective_end_date IS NULL
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Handle unresolved dimension records
# MAGIC Step 28.13 – Separate valid and invalid records

# COMMAND ----------

valid_df = mapped_df.filter(
    F.col("customer_sk").isNotNull()
)

rejected_df = (
    mapped_df
    .filter(F.col("customer_sk").isNull())
    .withColumn(
        "_rejection_reason",
        F.lit("NO_VALID_HISTORICAL_DIMENSION")
    )
    .withColumn(
        "_run_id",
        F.lit(run_id)
    )
    .withColumn(
        "_quarantine_timestamp",
        F.current_timestamp()
    )
)

display(valid_df)

display(rejected_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 28.14 – Store rejected records

# COMMAND ----------

(
    rejected_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(quarantine_table)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 28.15 – Validate record counts

# COMMAND ----------

source_count = policy_df.count()

valid_count = valid_df.count()

rejected_count = rejected_df.count()

if source_count != valid_count + rejected_count:

    raise RuntimeError(
        "Historical lookup count mismatch"
    )

print("Source:", source_count)
print("Valid:", valid_count)
print("Rejected:", rejected_count)

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Load historical fact table
# MAGIC Step 28.16 – Create fact table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.mart.fact_policy_temporal_test
# MAGIC (
# MAGIC     policy_id STRING,
# MAGIC     customer_id STRING,
# MAGIC     policy_date DATE,
# MAGIC     customer_sk BIGINT,
# MAGIC     annual_premium DECIMAL(18,2),
# MAGIC     currency STRING,
# MAGIC     created_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 28.17 – Prepare staging data

# COMMAND ----------

valid_df.createOrReplaceTempView(
    "historical_fact_staging"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 28.18 – Execute Delta MERGE

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.mart.fact_policy_temporal_test t
# MAGIC
# MAGIC USING historical_fact_staging s
# MAGIC
# MAGIC ON t.policy_id = s.policy_id
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT
# MAGIC (
# MAGIC     policy_id,
# MAGIC     customer_id,
# MAGIC     policy_date,
# MAGIC     customer_sk,
# MAGIC     annual_premium,
# MAGIC     currency,
# MAGIC     created_at
# MAGIC )
# MAGIC
# MAGIC VALUES
# MAGIC (
# MAGIC     s.policy_id,
# MAGIC     s.customer_id,
# MAGIC     s.policy_date,
# MAGIC     s.customer_sk,
# MAGIC     s.annual_premium,
# MAGIC     s.currency,
# MAGIC     current_timestamp()
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Post-processing validation
# MAGIC Step 28.19 – Validate stored fact data

# COMMAND ----------

stored_fact_df = spark.table(fact_table)

comparison_columns = [
    "policy_id",
    "customer_id",
    "policy_date",
    "customer_sk",
    "annual_premium",
    "currency"
]

expected_df = valid_df.select(
    *comparison_columns
)

actual_df = (
    stored_fact_df
    .join(
        valid_df.select("policy_id"),
        "policy_id",
        "left_semi"
    )
    .select(*comparison_columns)
)

if (
    expected_df.exceptAll(actual_df)
    .limit(1).count() > 0

    or

    actual_df.exceptAll(expected_df)
    .limit(1).count() > 0
):

    raise RuntimeError(
        "Fact reconciliation failed"
    )

print("Fact Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 28.20 – Validate financial reconciliation

# COMMAND ----------

def premium_total(df):

    return (
        df.groupBy("currency")
        .agg(
            F.sum("annual_premium")
            .alias("total_premium")
        )
    )

source_total = premium_total(policy_df)

processed_total = premium_total(
    actual_df.unionByName(
        rejected_df.select(*comparison_columns)
    )
)

if (
    source_total.exceptAll(processed_total)
    .limit(1).count() > 0

    or

    processed_total.exceptAll(source_total)
    .limit(1).count() > 0
):

    raise RuntimeError(
        "Financial reconciliation failed"
    )

print("Financial Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 28.21 – Validate historical relationships

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT f.*
# MAGIC
# MAGIC FROM insurance_dev.mart.fact_policy_temporal_test f
# MAGIC
# MAGIC LEFT ANTI JOIN
# MAGIC insurance_dev.mart.dim_customer_temporal_test d
# MAGIC
# MAGIC ON f.customer_sk = d.customer_sk
# MAGIC
# MAGIC AND f.customer_id = d.customer_id
# MAGIC
# MAGIC AND f.policy_date >= d.effective_start_date
# MAGIC
# MAGIC AND
# MAGIC (
# MAGIC     f.policy_date < d.effective_end_date
# MAGIC
# MAGIC     OR d.effective_end_date IS NULL
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Audit management
# MAGIC Step 28.22 – Create audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.temporal_lookup_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC     source_count BIGINT,
# MAGIC     valid_count BIGINT,
# MAGIC     rejected_count BIGINT,
# MAGIC     target_count BIGINT,
# MAGIC     processing_status STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 28.23 – Store audit information

# COMMAND ----------

audit_data = [
    (
        run_id,
        source_count,
        valid_count,
        rejected_count,
        actual_df.count(),
        "SUCCESS" if rejected_count == 0
        else "SUCCESS_WITH_REJECTIONS",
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
# MAGIC 13. Final business report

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
# MAGIC FROM insurance_dev.mart.fact_policy_temporal_test f
# MAGIC
# MAGIC INNER JOIN
# MAGIC insurance_dev.mart.dim_customer_temporal_test d
# MAGIC
# MAGIC ON f.customer_sk = d.customer_sk
# MAGIC
# MAGIC GROUP BY
# MAGIC     d.region,
# MAGIC     f.currency;