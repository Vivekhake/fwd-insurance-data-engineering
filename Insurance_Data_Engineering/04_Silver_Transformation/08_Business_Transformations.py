# Databricks notebook source
# MAGIC %md
# MAGIC Step 20.1 – Import required libraries

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    lit,
    when,
    round,
    datediff,
    months_between,
    current_date,
    current_timestamp,
    to_date,
    count,
    sum as spark_sum
)

import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 20.2 – Read Silver enriched data

# COMMAND ----------

policy_df = spark.table(
    "insurance_dev.silver.policy_enriched"
)

display(policy_df)

policy_df.printSchema()

print("Source Count:", policy_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Step 20.3 – Define reporting date

# COMMAND ----------

from datetime import date

reporting_date = date.today()

print("Reporting Date:", reporting_date)

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Financial business transformations
# MAGIC Step 20.4 – Calculate annual premium

# COMMAND ----------

transformed_df = policy_df.withColumn(

    "annual_premium",

    (
        col("monthly_premium") * lit(12)
    ).cast("decimal(20,2)")

)

display(
    transformed_df.select(
        "policy_id",
        "monthly_premium",
        "annual_premium"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Date-based business transformations
# MAGIC Step 20.5 – Calculate policy duration

# COMMAND ----------

# MAGIC %md
# MAGIC Step 20.6 – Calculate remaining maturity days

# COMMAND ----------

transformed_df = transformed_df.withColumn(

    "remaining_maturity_days",

    datediff(

        col("maturity_date"),

        lit(reporting_date)

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 20.7 – Calculate policy age

# COMMAND ----------

transformed_df = transformed_df.withColumn(

    "policy_age_days",

    datediff(

        lit(reporting_date),

        col("start_date")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Conditional business transformations
# MAGIC Step 20.8 – Create maturity category

# COMMAND ----------

transformed_df = transformed_df.withColumn(

    "maturity_category",

    when(
        col("remaining_maturity_days").isNull(),
        lit("UNKNOWN")
    )

    .when(
        col("remaining_maturity_days") < 0,
        lit("PAST_MATURITY_DATE")
    )

    .when(
        col("remaining_maturity_days") == 0,
        lit("MATURITY_TODAY")
    )

    .when(
        col("remaining_maturity_days") <= 30,
        lit("WITHIN_30_DAYS")
    )

    .when(
        col("remaining_maturity_days") <= 90,
        lit("WITHIN_90_DAYS")
    )

    .when(
        col("remaining_maturity_days") <= 180,
        lit("WITHIN_180_DAYS")
    )

    .otherwise(
        lit("ABOVE_180_DAYS")
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 20.9 – Create premium category

# COMMAND ----------

transformed_df = transformed_df.withColumn(

    "premium_category",

    when(
        col("annual_premium").isNull() |
        col("currency").isNull() |
        (col("currency") != "SGD"),
        lit("UNKNOWN")
    )

    .when(
        col("annual_premium") < 10000,
        lit("LOW")
    )

    .when(
        col("annual_premium") < 25000,
        lit("MEDIUM")
    )

    .when(
        col("annual_premium") < 50000,
        lit("HIGH")
    )

    .otherwise(
        lit("PREMIUM")
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 20.10 – Derive business policy status

# COMMAND ----------

transformed_df = transformed_df.withColumn(

    "business_policy_status",

    when(
        col("status").isin(
            "CANCELLED",
            "LAPSED",
            "SURRENDERED",
            "MATURED",
            "EXPIRED"
        ),
        col("status")
    )

    .when(
        col("status").isNull() |
        col("start_date").isNull() |
        col("maturity_date").isNull(),
        lit("UNKNOWN")
    )

    .when(
        col("start_date") > lit(reporting_date),
        lit("NOT_STARTED")
    )

    .when(
        col("maturity_date") <= lit(reporting_date),
        lit("MATURITY_REVIEW_REQUIRED")
    )

    .when(
        col("status") == "ACTIVE",
        lit("ACTIVE")
    )

    .otherwise(
        col("status")
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 20.11 – Create transformation configuration

# COMMAND ----------

transformation_config = [

    {
        "column_name": "annual_premium",
        "expression": """
            CAST(
                monthly_premium * 12
                AS DECIMAL(20,2)
            )
        """
    },

    {
        "column_name": "policy_duration_years",
        "expression": """
            ROUND(
                months_between(
                    maturity_date,
                    start_date
                ) / 12,
                2
            )
        """
    },

    {
        "column_name": "remaining_maturity_days",
        "expression": f"""
            datediff(
                maturity_date,
                DATE '{reporting_date.isoformat()}'
            )
        """
    },

    {
        "column_name": "policy_age_days",
        "expression": f"""
            datediff(
                DATE '{reporting_date.isoformat()}',
                start_date
            )
        """
    }

]

# COMMAND ----------

# MAGIC %md
# MAGIC Step 20.12 – Create reusable function

# COMMAND ----------

from pyspark.sql.functions import expr

def apply_business_transformations(
    df,
    transformation_config
):

    for config in transformation_config:

        column_name = config["column_name"]

        expression = config["expression"]

        df = df.withColumn(

            column_name,

            expr(expression)

        )

    return df

# COMMAND ----------

# MAGIC %md
# MAGIC Step 20.13 – Execute reusable function

# COMMAND ----------

dynamic_df = apply_business_transformations(

    policy_df,

    transformation_config

)

display(dynamic_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 20.14 – Validate business calculations

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    months_between,
    round
)

transformed_df = transformed_df.withColumn(
    "policy_duration_years",
    round(
        months_between(
            col("maturity_date"),
            col("start_date")
        ) / 12,
        2
    )
)

# COMMAND ----------

display(
    transformed_df.select(
        "policy_id",
        "start_date",
        "maturity_date",
        "policy_duration_years"
    )
)

# COMMAND ----------

invalid_business_df = transformed_df.filter(

    col("monthly_premium").isNull() |

    (col("monthly_premium") < 0) |

    col("start_date").isNull() |

    col("maturity_date").isNull() |

    (col("maturity_date") < col("start_date")) |

    col("annual_premium").isNull() |

    (col("annual_premium") < 0) |

    (col("policy_duration_years") < 0)

)

display(invalid_business_df)

invalid_count = invalid_business_df.count()

print("Invalid Business Records:", invalid_count)

# COMMAND ----------

if invalid_count > 0:

    raise RuntimeError(
        "Business transformation validation failed"
    )

else:

    print("Business Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 20.15 – Perform record count reconciliation

# COMMAND ----------

source_count = policy_df.count()

target_count = transformed_df.count()

if source_count != target_count:

    raise RuntimeError(
        "Record count mismatch"
    )

print("Source Count:", source_count)

print("Target Count:", target_count)

print("Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 20.16 – Perform financial reconciliation

# COMMAND ----------

financial_summary = (

    transformed_df

    .groupBy("currency")

    .agg(

        spark_sum("monthly_premium")
        .alias("total_monthly_premium"),

        spark_sum("annual_premium")
        .alias("total_annual_premium")

    )

    .withColumn(

        "expected_annual_premium",

        col("total_monthly_premium") * 12

    )

    .withColumn(

        "difference",

        col("total_annual_premium") -
        col("expected_annual_premium")

    )

)

display(financial_summary)

# COMMAND ----------

financial_errors = financial_summary.filter(

    col("difference").isNull() |

    (col("difference") != 0)

).count()

if financial_errors > 0:

    raise RuntimeError(
        "Financial reconciliation failed"
    )

print("Financial Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Store transformed data in Silver
# MAGIC Step 20.17 – Add technical metadata

# COMMAND ----------

run_id = str(uuid.uuid4())

transformed_df = (

    transformed_df

    .withColumn(
        "_transformation_run_id",
        lit(run_id)
    )

    .withColumn(
        "_reporting_date",
        lit(reporting_date)
    )

    .withColumn(
        "_transformation_timestamp",
        current_timestamp()
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 20.18 – Write into Delta table

# COMMAND ----------

(
    transformed_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(

        "insurance_dev.silver.policy_transformed"

    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Business transformation audit management
# MAGIC Step 20.19 – Create audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.transformation_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC     dataset_name STRING,
# MAGIC     source_count BIGINT,
# MAGIC     target_count BIGINT,
# MAGIC     derived_column_count INT,
# MAGIC     invalid_count BIGINT,
# MAGIC     reporting_date DATE,
# MAGIC     processing_status STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 20.20 – Generate audit results

# COMMAND ----------

stored_count = spark.table(
    "insurance_dev.silver.policy_transformed"
).count()

if source_count != stored_count:

    raise RuntimeError(
        "Stored record count mismatch"
    )

audit_data = [

    (
        run_id,
        "policy",
        source_count,
        stored_count,
        7,
        invalid_count,
        reporting_date,
        "SUCCESS"
    )

]

audit_schema = """
    run_id STRING,
    dataset_name STRING,
    source_count LONG,
    target_count LONG,
    derived_column_count INT,
    invalid_count LONG,
    reporting_date DATE,
    processing_status STRING
"""

audit_df = spark.createDataFrame(

    audit_data,

    schema=audit_schema

).withColumn(

    "execution_timestamp",

    current_timestamp()

)

display(audit_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 20.21 – Store audit results

# COMMAND ----------

(
    audit_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(

        "insurance_dev.operations.transformation_audit"

    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Step 20 – Final output verification
# MAGIC Output 1 – Verify transformed data

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     policy_id,
# MAGIC     monthly_premium,
# MAGIC     annual_premium,
# MAGIC     policy_duration_years,
# MAGIC     remaining_maturity_days,
# MAGIC     maturity_category,
# MAGIC     premium_category,
# MAGIC     business_policy_status
# MAGIC
# MAGIC FROM insurance_dev.silver.policy_transformed
# MAGIC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 2 – Verify maturity category distribution

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     maturity_category,
# MAGIC     COUNT(*) AS total_records
# MAGIC
# MAGIC FROM insurance_dev.silver.policy_transformed
# MAGIC
# MAGIC GROUP BY maturity_category
# MAGIC
# MAGIC ORDER BY total_records DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 3 – Verify audit history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.transformation_audit
# MAGIC
# MAGIC ORDER BY execution_timestamp DESC;