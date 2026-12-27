# Databricks notebook source
# MAGIC %md
# MAGIC Step 34.1 – Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime, timezone

import uuid

run_id = str(uuid.uuid4())

# COMMAND ----------

# MAGIC %md
# MAGIC Step 34.2 – Verify available source tables

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN insurance_dev.silver;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN insurance_dev.bronze;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 34.3 – Perform source schema analysis

# COMMAND ----------

source_tables = [

    "insurance_dev.silver.customer_scd2",

    "insurance_dev.bronze.insurance_product_raw",

    "insurance_dev.bronze.agent_raw",

    "insurance_dev.silver.policy_transformed"

]

for table_name in source_tables:

    print(f"\nTable: {table_name}")

    if spark.catalog.tableExists(table_name):

        spark.table(table_name).printSchema()

    else:

        print("TABLE NOT AVAILABLE")

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Create Customer Dimension
# MAGIC Step 34.4 – Create Delta Table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.mart.dim_customer
# MAGIC (
# MAGIC     customer_sk STRING NOT NULL,
# MAGIC
# MAGIC     customer_id STRING NOT NULL,
# MAGIC
# MAGIC     customer_name STRING,
# MAGIC
# MAGIC     email STRING,
# MAGIC
# MAGIC     phone STRING,
# MAGIC
# MAGIC     region STRING,
# MAGIC
# MAGIC     date_of_birth DATE,
# MAGIC
# MAGIC     status STRING,
# MAGIC
# MAGIC     effective_start_date TIMESTAMP,
# MAGIC
# MAGIC     effective_end_date TIMESTAMP,
# MAGIC
# MAGIC     is_active BOOLEAN,
# MAGIC
# MAGIC     record_hash STRING,
# MAGIC
# MAGIC     created_at TIMESTAMP,
# MAGIC
# MAGIC     updated_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Create Product Dimension
# MAGIC Step 34.5 – Create Delta Table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.mart.dim_product
# MAGIC (
# MAGIC     product_sk STRING NOT NULL,
# MAGIC
# MAGIC     product_id STRING NOT NULL,
# MAGIC
# MAGIC     product_name STRING,
# MAGIC
# MAGIC     product_category STRING,
# MAGIC
# MAGIC     product_status STRING,
# MAGIC
# MAGIC     created_at TIMESTAMP,
# MAGIC
# MAGIC     updated_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Create Agent Dimension
# MAGIC Step 34.6 – Create Delta Table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.mart.dim_agent
# MAGIC (
# MAGIC     agent_sk STRING NOT NULL,
# MAGIC
# MAGIC     agent_id STRING NOT NULL,
# MAGIC
# MAGIC     agent_name STRING,
# MAGIC
# MAGIC     branch STRING,
# MAGIC
# MAGIC     region STRING,
# MAGIC
# MAGIC     agent_status STRING,
# MAGIC
# MAGIC     created_at TIMESTAMP,
# MAGIC
# MAGIC     updated_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Create Date Dimension
# MAGIC Step 34.7 – Create Delta Table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.mart.dim_date
# MAGIC (
# MAGIC     date_sk INT NOT NULL,
# MAGIC
# MAGIC     full_date DATE NOT NULL,
# MAGIC
# MAGIC     day_of_month INT,
# MAGIC
# MAGIC     day_name STRING,
# MAGIC
# MAGIC     month_number INT,
# MAGIC
# MAGIC     month_name STRING,
# MAGIC
# MAGIC     quarter_number INT,
# MAGIC
# MAGIC     year INT,
# MAGIC
# MAGIC     is_weekend BOOLEAN,
# MAGIC
# MAGIC     is_month_end BOOLEAN,
# MAGIC
# MAGIC     is_year_end BOOLEAN
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 34.8 – Generate sample customer data

# COMMAND ----------

customer_data = [

    ("C101", "Amit", "JURONG", "2025-01-01"),

    ("C101", "Amit", "WOODLANDS", "2026-06-01"),

    ("C102", "Rahul", "TAMPINES", "2025-01-01")

]

customer_demo_df = spark.createDataFrame(

    customer_data,

    """
    customer_id STRING,
    customer_name STRING,
    region STRING,
    effective_start_date STRING
    """

)

customer_demo_df = customer_demo_df.withColumn(

    "effective_start_date",

    F.to_timestamp("effective_start_date")

)

display(customer_demo_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 34.9 – Generate deterministic Surrogate Keys

# COMMAND ----------

customer_demo_df = customer_demo_df.withColumn(

    "customer_sk",

    F.sha2(

        F.to_json(

            F.struct(

                "customer_id",

                "effective_start_date"

            ),

            {"ignoreNullFields": "false"}

        ),

        256

    )

)

display(customer_demo_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 34.10 – Validate Surrogate Key uniqueness

# COMMAND ----------

duplicate_keys_df = (

    customer_demo_df

    .groupBy("customer_sk")

    .count()

    .filter(F.col("count") > 1)

)

if duplicate_keys_df.limit(1).count() > 0:

    raise RuntimeError(
        "Duplicate surrogate keys detected"
    )

print("Surrogate Key Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Implement reusable Dimension Key Validation
# MAGIC Step 34.11 – Create validation function

# COMMAND ----------

def validate_dimension_key(df, key_column):

    if key_column not in df.columns:

        raise RuntimeError(
            f"Missing key column: {key_column}"
        )

    invalid_keys = (

        df.filter(

            F.col(key_column).isNull()

            |

            (
                F.trim(
                    F.col(key_column).cast("string")
                ) == ""
            )

        )

        .count()

    )

    duplicate_keys = (

        df.groupBy(key_column)

        .count()

        .filter(F.col("count") > 1)

        .count()

    )

    if invalid_keys > 0 or duplicate_keys > 0:

        raise RuntimeError(

            f"Dimension validation failed. "

            f"Invalid keys: {invalid_keys}, "

            f"Duplicate keys: {duplicate_keys}"

        )

    print(
        f"{key_column} Validation SUCCESS"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 34.12 – Execute validation

# COMMAND ----------

validate_dimension_key(

    customer_demo_df,

    "customer_sk"

)

# COMMAND ----------

# MAGIC %md
# MAGIC 14. Implement Dimension Configuration Framework
# MAGIC Step 34.13 – Create configuration table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.dimension_config
# MAGIC (
# MAGIC     dimension_name STRING,
# MAGIC
# MAGIC     source_table STRING,
# MAGIC
# MAGIC     target_table STRING,
# MAGIC
# MAGIC     business_key STRING,
# MAGIC
# MAGIC     surrogate_key STRING,
# MAGIC
# MAGIC     scd_type STRING,
# MAGIC
# MAGIC     is_active BOOLEAN
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 34.14 – Register dimensions

# COMMAND ----------

dimension_config = [

    (

        "customer",

        "insurance_dev.silver.customer_scd2",

        "insurance_dev.mart.dim_customer",

        "customer_id",

        "customer_sk",

        "SCD_TYPE_2",

        True

    ),

    (

        "product",

        "insurance_dev.bronze.insurance_product_raw",

        "insurance_dev.mart.dim_product",

        "product_id",

        "product_sk",

        "SCD_TYPE_1",

        True

    ),

    (

        "agent",

        "insurance_dev.bronze.agent_raw",

        "insurance_dev.mart.dim_agent",

        "agent_id",

        "agent_sk",

        "SCD_TYPE_1",

        True

    ),

    (

        "date",

        "GENERATED_CALENDAR",

        "insurance_dev.mart.dim_date",

        "full_date",

        "date_sk",

        "STATIC",

        True

    )

]

config_table = (

    "insurance_dev.operations.dimension_config"

)

config_df = spark.createDataFrame(

    dimension_config,

    spark.table(config_table).schema

)

config_df.createOrReplaceTempView(

    "dimension_config_staging"

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 34.15 – Store configuration using MERGE

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.operations.dimension_config t
# MAGIC
# MAGIC USING dimension_config_staging s
# MAGIC
# MAGIC ON t.dimension_name = s.dimension_name
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 34.16 – Verify configuration

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM insurance_dev.operations.dimension_config;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 34.17 – Define Primary Key constraints

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC ALTER TABLE insurance_dev.mart.dim_customer
# MAGIC
# MAGIC ADD CONSTRAINT pk_dim_customer
# MAGIC
# MAGIC PRIMARY KEY (customer_sk) NOT ENFORCED;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC ALTER TABLE insurance_dev.mart.dim_product
# MAGIC
# MAGIC ADD CONSTRAINT pk_dim_product
# MAGIC
# MAGIC PRIMARY KEY (product_sk) NOT ENFORCED;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC ALTER TABLE insurance_dev.mart.dim_agent
# MAGIC
# MAGIC ADD CONSTRAINT pk_dim_agent
# MAGIC
# MAGIC PRIMARY KEY (agent_sk) NOT ENFORCED;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC ALTER TABLE insurance_dev.mart.dim_date
# MAGIC
# MAGIC ADD CONSTRAINT pk_dim_date
# MAGIC
# MAGIC PRIMARY KEY (date_sk) NOT ENFORCED;

# COMMAND ----------

# MAGIC %md
# MAGIC 16. Implement Dimension Design Audit
# MAGIC Step 34.18 – Create audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.dimension_design_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC
# MAGIC     dimension_name STRING,
# MAGIC
# MAGIC     target_table STRING,
# MAGIC
# MAGIC     column_count BIGINT,
# MAGIC
# MAGIC     surrogate_key STRING,
# MAGIC
# MAGIC     validation_status STRING,
# MAGIC
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 34.19 – Validate Dimension Table structures

# COMMAND ----------

audit_results = []

configs = (

    spark.table(config_table)

    .filter(F.col("is_active") == True)

    .collect()

)

for config in configs:

    target_table = config["target_table"]

    surrogate_key = config["surrogate_key"]

    business_key = config["business_key"]

    if spark.catalog.tableExists(target_table):

        target_df = spark.table(target_table)

        column_count = len(target_df.columns)

        required_columns = [

            surrogate_key,

            business_key

        ]

        status = (

            "SUCCESS"

            if all(

                c in target_df.columns

                for c in required_columns

            )

            else "FAILED"

        )

    else:

        column_count = 0

        status = "FAILED"

    audit_results.append(

        (

            run_id,

            config["dimension_name"],

            target_table,

            column_count,

            surrogate_key,

            status,

            datetime.now(timezone.utc)

        )

    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 34.20 – Store audit results

# COMMAND ----------

audit_table = (

    "insurance_dev.operations.dimension_design_audit"

)

audit_df = spark.createDataFrame(

    audit_results,

    spark.table(audit_table).schema

)

(

    audit_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(audit_table)

)

display(audit_df)

if any(row[5] == "FAILED" for row in audit_results):

    raise RuntimeError(
        "Dimension design validation failed"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 17. Verify final output
# MAGIC Step 34.21 – Verify created Dimension Tables

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN insurance_dev.mart;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 34.22 – Verify table structures

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE TABLE insurance_dev.mart.dim_customer;