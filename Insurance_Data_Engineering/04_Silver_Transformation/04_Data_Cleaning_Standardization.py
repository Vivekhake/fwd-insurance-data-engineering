# Databricks notebook source
# MAGIC %md
# MAGIC Step 16.1 – Import required libraries

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    trim,
    upper,
    lower,
    initcap,
    regexp_replace,
    when,
    lit,
    expr,
    current_timestamp,
    count
)

from pyspark.sql.types import StringType

import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 16.2 – Read validated Customer table

# COMMAND ----------

customer_df = spark.table(
    "insurance_dev.silver.customer_validated"
)

display(customer_df)

customer_df.printSchema()

print("Source Count:", customer_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Customer data cleaning
# MAGIC Step 16.3 – Remove unwanted spaces

# COMMAND ----------

customer_clean_df = (

    customer_df

    .withColumn(
        "customer_id",
        trim(col("customer_id"))
    )

    .withColumn(
        "customer_name",
        trim(col("customer_name"))
    )

    .withColumn(
        "email",
        trim(col("email"))
    )

    .withColumn(
        "region",
        trim(col("region"))
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 16.4 – Standardize customer names

# COMMAND ----------

customer_clean_df = (

    customer_clean_df

    .withColumn(
        "customer_name",

        initcap(
            regexp_replace(
                col("customer_name"),
                r"\s+",
                " "
            )
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 16.5 – Standardize email addresses

# COMMAND ----------

customer_clean_df = (

    customer_clean_df

    .withColumn(
        "email",
        lower(col("email"))
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 16.6 – Standardize region and status

# COMMAND ----------

customer_clean_df = (

    customer_clean_df

    .withColumn(
        "region",
        upper(trim(col("region")))
    )

    .withColumn(
        "status",
        upper(trim(col("status")))
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 16.7 – Convert date and timestamp columns

# COMMAND ----------

customer_clean_df = (

    customer_clean_df

    .withColumn(
        "date_of_birth",

        expr(
            "try_cast(date_of_birth AS DATE)"
        )
    )

    .withColumn(
        "updated_at",

        expr(
            "try_cast(updated_at AS TIMESTAMP)"
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 16.8 – Standardize missing optional values

# COMMAND ----------

customer_clean_df = (

    customer_clean_df

    .withColumn(

        "region",

        when(
            col("region").isNull() |
            (col("region") == ""),

            lit("UNKNOWN")
        )

        .otherwise(
            col("region")
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Policy data cleaning
# MAGIC Step 16.9 – Read Policy validated table

# COMMAND ----------

policy_df = spark.table(
    "insurance_dev.silver.policy_validated"
)

display(policy_df)

policy_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 16.10 – Apply Policy transformations

# COMMAND ----------

policy_clean_df = (

    policy_df

    .withColumn(
        "policy_id",
        trim(col("policy_id"))
    )

    .withColumn(
        "customer_id",
        trim(col("customer_id"))
    )

    .withColumn(
        "product_id",
        trim(col("product_id"))
    )

    .withColumn(
        "agent_id",
        trim(col("agent_id"))
    )

    .withColumn(
        "status",
        upper(trim(col("status")))
    )

    .withColumn(
        "currency",
        upper(trim(col("currency")))
    )

    .withColumn(
        "start_date",
        expr("try_cast(start_date AS DATE)")
    )

    .withColumn(
        "maturity_date",
        expr("try_cast(maturity_date AS DATE)")
    )

    .withColumn(
        "monthly_premium",

        expr(
            "try_cast(monthly_premium AS DECIMAL(18,2))"
        )
    )

    .withColumn(
        "updated_at",

        expr(
            "try_cast(updated_at AS TIMESTAMP)"
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Create reusable cleaning framework
# MAGIC Step 16.11 – Create generic string cleaning function

# COMMAND ----------

def clean_string_columns(df):

    return df.select(

        *[

            trim(col(field.name)).alias(field.name)

            if (
                isinstance(field.dataType, StringType)
                and not field.name.startswith("_")
            )

            else col(field.name)

            for field in df.schema.fields
        ]
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 16.12 – Create transformation configuration

# COMMAND ----------

cleaning_config = {

    "customer": {

        "uppercase": [
            "region",
            "status"
        ],

        "lowercase": [
            "email"
        ],

        "titlecase": [
            "customer_name"
        ],

        "date_columns": [
            "date_of_birth"
        ],

        "timestamp_columns": [
            "updated_at"
        ],

        "decimal_columns": []
    },

    "policy": {

        "uppercase": [
            "status",
            "currency"
        ],

        "lowercase": [],

        "titlecase": [],

        "date_columns": [
            "start_date",
            "maturity_date"
        ],

        "timestamp_columns": [
            "updated_at"
        ],

        "decimal_columns": [
            "monthly_premium"
        ]
    }
}

# COMMAND ----------

# MAGIC %md
# MAGIC Step 16.13 – Create reusable transformation function

# COMMAND ----------

def standardize_dataset(df, config):

    configured_columns = {

        column_name

        for columns in config.values()

        for column_name in columns
    }

    missing_columns = (
        configured_columns - set(df.columns)
    )

    if missing_columns:

        raise ValueError(
            f"Missing columns: {missing_columns}"
        )

    df = clean_string_columns(df)

    for c in config.get("uppercase", []):

        df = df.withColumn(
            c,
            upper(col(c))
        )

    for c in config.get("lowercase", []):

        df = df.withColumn(
            c,
            lower(col(c))
        )

    for c in config.get("titlecase", []):

        df = df.withColumn(
            c,

            initcap(
                regexp_replace(
                    col(c),
                    r"\s+",
                    " "
                )
            )
        )

    for c in config.get("date_columns", []):

        df = df.withColumn(
            c,
            expr(f"try_cast(`{c}` AS DATE)")
        )

    for c in config.get("timestamp_columns", []):

        df = df.withColumn(
            c,

            expr(
                f"try_cast(`{c}` AS TIMESTAMP)"
            )
        )

    for c in config.get("decimal_columns", []):

        df = df.withColumn(
            c,

            expr(
                f"try_cast(`{c}` AS DECIMAL(18,2))"
            )
        )

    return df

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Post-transformation data quality validation
# MAGIC Step 16.14 – Check data type conversion failures

# COMMAND ----------

def validate_type_conversions(df, config):

    type_mapping = {

        "date_columns": "DATE",

        "timestamp_columns": "TIMESTAMP",

        "decimal_columns": "DECIMAL(18,2)"
    }

    checks = []

    for config_key, target_type in type_mapping.items():

        for c in config.get(config_key, []):

            invalid_condition = (

                col(c).isNotNull() &

                expr(
                    f"try_cast(`{c}` AS {target_type})"
                ).isNull()
            )

            checks.append(

                count(
                    when(invalid_condition, 1)
                ).alias(c)
            )

    if not checks:

        return {}

    result = df.agg(*checks).first()

    return result.asDict()

# COMMAND ----------

# MAGIC %md
# MAGIC Execute:

# COMMAND ----------

conversion_results = validate_type_conversions(

    customer_df,

    cleaning_config["customer"]
)

print(conversion_results)

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Dynamic execution for Customer and Policy
# MAGIC Step 16.15 – Create reusable processing function

# COMMAND ----------

def process_cleaning(dataset_name):

    source_table = (
        f"insurance_dev.silver."
        f"{dataset_name}_validated"
    )

    target_table = (
        f"insurance_dev.silver."
        f"{dataset_name}_cleaned"
    )

    run_id = str(uuid.uuid4())

    source_df = spark.table(source_table)

    source_count = source_df.count()

    config = cleaning_config[dataset_name]

    # Validate conversions before cleaning

    conversion_results = (
        validate_type_conversions(
            source_df,
            config
        )
    )

    failed_conversions = {

        c: n

        for c, n in conversion_results.items()

        if n > 0
    }

    if failed_conversions:

        raise RuntimeError(

            f"Conversion failures in "
            f"{dataset_name}: "
            f"{failed_conversions}"
        )

    # Apply reusable cleaning

    cleaned_df = standardize_dataset(
        source_df,
        config
    )

    # Customer-specific business rule

    if dataset_name == "customer":

        cleaned_df = cleaned_df.withColumn(

            "region",

            when(
                col("region").isNull() |
                (col("region") == ""),

                lit("UNKNOWN")
            )

            .otherwise(col("region"))
        )

    # Add technical metadata

    cleaned_df = (

        cleaned_df

        .withColumn(
            "_cleaning_run_id",
            lit(run_id)
        )

        .withColumn(
            "_cleaning_timestamp",
            current_timestamp()
        )
    )

    cleaned_count = cleaned_df.count()

    # Reconciliation

    if source_count != cleaned_count:

        raise RuntimeError(
            f"Count mismatch: {dataset_name}"
        )

    # Write cleaned records

    (
        cleaned_df.write

        .format("delta")

        .mode("overwrite")

        .saveAsTable(target_table)
    )

    target_count = spark.table(
        target_table
    ).count()

    if source_count != target_count:

        raise RuntimeError(
            f"Target count mismatch: {dataset_name}"
        )

    return (

        run_id,
        dataset_name,
        source_count,
        target_count,
        "SUCCESS"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 16.16 – Execute dynamic pipeline

# COMMAND ----------

datasets = [
    "customer",
    "policy"
]

results = []

failed_datasets = []

for dataset in datasets:

    try:

        result = process_cleaning(dataset)

        results.append(result)

        print(
            dataset,
            "SUCCESS"
        )

    except Exception as e:

        failed_datasets.append(dataset)

        print(
            dataset,
            "FAILED",
            str(e)
        )

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Create cleaning audit table
# MAGIC Step 16.17 – Create Delta audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.cleaning_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC     dataset_name STRING,
# MAGIC     source_count BIGINT,
# MAGIC     target_count BIGINT,
# MAGIC     processing_status STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 16.18 – Generate and store final summary

# COMMAND ----------

summary_schema = """
    run_id STRING,
    dataset_name STRING,
    source_count LONG,
    target_count LONG,
    processing_status STRING
"""

summary_df = spark.createDataFrame(

    results,

    schema=summary_schema
)

summary_df = summary_df.withColumn(

    "execution_timestamp",

    current_timestamp()
)

display(summary_df)

# COMMAND ----------

(
    summary_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(
        "insurance_dev.operations.cleaning_audit"
    )
)

# COMMAND ----------

if failed_datasets:

    raise RuntimeError(

        f"Failed datasets: {failed_datasets}"
    )

else:

    print(
        "Data cleaning completed successfully"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Step 16 – Final output verification
# MAGIC Output 1 – Verify Silver tables

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN insurance_dev.silver;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 2 – Verify Customer cleaned data

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     email,
# MAGIC     region,
# MAGIC     date_of_birth,
# MAGIC     status,
# MAGIC     updated_at
# MAGIC
# MAGIC FROM insurance_dev.silver.customer_cleaned
# MAGIC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 3 – Verify Policy schema

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE TABLE
# MAGIC insurance_dev.silver.policy_cleaned;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 4 – Final execution summary

# COMMAND ----------

display(summary_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Output 5 – Verify cleaning audit

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM insurance_dev.operations.cleaning_audit
# MAGIC ORDER BY execution_timestamp DESC;

# COMMAND ----------

