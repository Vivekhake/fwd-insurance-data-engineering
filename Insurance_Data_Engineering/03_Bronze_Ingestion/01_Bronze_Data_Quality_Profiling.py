# Databricks notebook source
# MAGIC %md
# MAGIC Next Step 13 – Bronze Data Quality Profiling

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13.1 – Read Customer Bronze table

# COMMAND ----------

customer_df = spark.table(
    "insurance_dev.bronze.customer_raw"
)

display(customer_df)

customer_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13.2 – Check total record count

# COMMAND ----------

total_count = customer_df.count()

print("Total Records:", total_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13.3 – Identify NULL values

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    count,
    when
)

null_profile_df = customer_df.select(

    *[
        count(
            when(col(c).isNull(), 1)
        ).alias(c)

        for c in customer_df.columns
    ]
)

display(null_profile_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13.4 – Identify NULL and empty string values

# COMMAND ----------

from pyspark.sql.functions import trim

missing_df = customer_df.filter(

    col("customer_id").isNull() |

    (trim(col("customer_id")) == "")

)

display(missing_df)

print("Missing Customer IDs:", missing_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13.5 – Identify duplicate customer IDs

# COMMAND ----------

from pyspark.sql.functions import count

duplicate_df = (
    customer_df

    .filter(
        col("customer_id").isNotNull() &
        (trim(col("customer_id")) != "")
    )

    .groupBy("customer_id")

    .agg(
        count("*").alias("record_count")
    )

    .filter(
        col("record_count") > 1
    )
)

display(duplicate_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13.6 – Identify invalid dates

# COMMAND ----------

from pyspark.sql.functions import expr

invalid_dates_df = customer_df.filter(

    col("date_of_birth").isNotNull() &

    expr(
        "try_cast(date_of_birth AS DATE)"
    ).isNull()

)

display(invalid_dates_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13.7 – Identify invalid premium amounts

# COMMAND ----------

policy_df = spark.table(
    "insurance_dev.bronze.policy_raw"
)

# COMMAND ----------

invalid_premium_df = policy_df.filter(

    col("monthly_premium").isNull() |

    expr(
        "try_cast(monthly_premium AS DECIMAL(18,2))"
    ).isNull() |

    (
        expr(
            "try_cast(monthly_premium AS DECIMAL(18,2))"
        ) < 0
    )
)

display(invalid_premium_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13.8 – Validate referential integrity

# COMMAND ----------

valid_customer_keys = (
    customer_df

    .filter(
        col("customer_id").isNotNull() &
        (trim(col("customer_id")) != "")
    )

    .select("customer_id")

    .distinct()
)

# COMMAND ----------

invalid_policy_df = (

    policy_df

    .filter(
        col("customer_id").isNotNull() &
        (trim(col("customer_id")) != "")
    )

    .join(
        valid_customer_keys,
        on="customer_id",
        how="left_anti"
    )
)

display(invalid_policy_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13.9 – Create reusable profiling function

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    count,
    when,
    trim
)

def profile_table(table_name):

    df = spark.table(table_name)

    business_columns = [
        c for c in df.columns
        if not c.startswith("_")
    ]

    total_records = df.count()

    expressions = []

    for column_name in business_columns:

        missing_condition = (

            col(column_name).isNull() |

            (
                trim(
                    col(column_name).cast("string")
                ) == ""
            )
        )

        expressions.append(

            count(
                when(missing_condition, 1)
            ).alias(column_name)

        )

    profile_result = (
        df.agg(*expressions).first()
    )

    results = []

    for column_name in business_columns:

        missing_count = profile_result[column_name]

        missing_percentage = (

            round(
                missing_count * 100.0 / total_records,
                2
            )

            if total_records > 0

            else 0.0
        )

        results.append((

            table_name,
            column_name,
            total_records,
            missing_count,
            missing_percentage

        ))

    return results

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13.10 – Read original Bronze table configurations

# COMMAND ----------

active_tables = (

    spark.table(
        "insurance_dev.operations.source_config"
    )

    .filter(
        (col("is_active") == True) &
        (col("load_type") == "FULL")
    )

    .select("target_table")

    .distinct()

    .collect()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13.11 – Execute profiling dynamically

# COMMAND ----------

all_results = []

for row in active_tables:

    table_name = row["target_table"]

    result = profile_table(table_name)

    all_results.extend(result)

    print("Profiled:", table_name)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13.12 – Create profiling DataFrame

# COMMAND ----------

profile_schema = """
    table_name STRING,
    column_name STRING,
    total_records LONG,
    missing_count LONG,
    missing_percentage DOUBLE
"""

quality_profile_df = spark.createDataFrame(

    all_results,

    schema=profile_schema
)

display(quality_profile_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13.13 – Add profiling metadata

# COMMAND ----------

from pyspark.sql.functions import (
    lit,
    current_timestamp
)

import uuid

profile_run_id = str(uuid.uuid4())

quality_profile_df = (

    quality_profile_df

    .withColumn(
        "profile_run_id",
        lit(profile_run_id)
    )

    .withColumn(
        "profiling_timestamp",
        current_timestamp()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13.14 – Write report into Delta table

# COMMAND ----------

(
    quality_profile_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(
        "insurance_dev.operations.data_quality_profile"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13.15 – Identify problematic columns

# COMMAND ----------

display(

    spark.table(
        "insurance_dev.operations.data_quality_profile"
    )

    .filter(
        (col("profile_run_id") == profile_run_id) &
        (col("missing_count") > 0)
    )

    .orderBy(
        col("missing_percentage").desc()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC [ ] Create Bronze profiling notebook
# MAGIC [ ] Read Customer Bronze table
# MAGIC [ ] Verify 202 customer records
# MAGIC [ ] Identify NULL values
# MAGIC [ ] Identify empty values
# MAGIC [ ] Identify duplicate customer IDs
# MAGIC [ ] Identify invalid dates
# MAGIC [ ] Validate premium amounts
# MAGIC [ ] Implement LEFT ANTI JOIN validation
# MAGIC [ ] Create reusable profiling function
# MAGIC [ ] Profile all 11 original Bronze tables
# MAGIC [ ] Generate profiling run ID
# MAGIC [ ] Store profiling report in Delta
# MAGIC [ ] Verify problematic columns