# Databricks notebook source
# MAGIC %md
# MAGIC Step 14.1 – Create Data Quality Rules Table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.dq_rules
# MAGIC (
# MAGIC     rule_id STRING,
# MAGIC     dataset_name STRING,
# MAGIC     target_table STRING,
# MAGIC     column_name STRING,
# MAGIC     rule_type STRING,
# MAGIC     rule_expression STRING,
# MAGIC     severity STRING,
# MAGIC     failure_action STRING,
# MAGIC     description STRING,
# MAGIC     is_active BOOLEAN
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 14.2 – Understand Severity and Failure Action

# COMMAND ----------

# MAGIC %md
# MAGIC Step 14.3 – Verify actual source columns

# COMMAND ----------

customer_df = spark.table(
    "insurance_dev.bronze.customer_raw"
)

policy_df = spark.table(
    "insurance_dev.bronze.policy_raw"
)

print("Customer Columns:", customer_df.columns)

print("Policy Columns:", policy_df.columns)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 14.4 – Register initial validation rules

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO insurance_dev.operations.dq_rules AS t
# MAGIC
# MAGIC USING (
# MAGIC
# MAGIC     SELECT * FROM VALUES
# MAGIC
# MAGIC     (
# MAGIC         'DQ001',
# MAGIC         'customer',
# MAGIC         'insurance_dev.bronze.customer_raw',
# MAGIC         'customer_id',
# MAGIC         'NOT_NULL',
# MAGIC         'customer_id IS NOT NULL AND trim(customer_id) != ""',
# MAGIC         'CRITICAL',
# MAGIC         'QUARANTINE',
# MAGIC         'Customer ID must be available',
# MAGIC         true
# MAGIC     ),
# MAGIC
# MAGIC     (
# MAGIC         'DQ002',
# MAGIC         'customer',
# MAGIC         'insurance_dev.bronze.customer_raw',
# MAGIC         'customer_name',
# MAGIC         'NOT_EMPTY',
# MAGIC         'customer_name IS NOT NULL AND trim(customer_name) != ""',
# MAGIC         'HIGH',
# MAGIC         'QUARANTINE',
# MAGIC         'Customer name must be available',
# MAGIC         true
# MAGIC     ),
# MAGIC
# MAGIC     (
# MAGIC         'DQ003',
# MAGIC         'customer',
# MAGIC         'insurance_dev.bronze.customer_raw',
# MAGIC         'date_of_birth',
# MAGIC         'DATE_FORMAT',
# MAGIC         'try_cast(date_of_birth AS DATE) IS NOT NULL',
# MAGIC         'HIGH',
# MAGIC         'QUARANTINE',
# MAGIC         'Customer DOB must be a valid date',
# MAGIC         true
# MAGIC     ),
# MAGIC
# MAGIC     (
# MAGIC         'DQ004',
# MAGIC         'policy',
# MAGIC         'insurance_dev.bronze.policy_raw',
# MAGIC         'policy_id',
# MAGIC         'NOT_NULL',
# MAGIC         'policy_id IS NOT NULL AND trim(policy_id) != ""',
# MAGIC         'CRITICAL',
# MAGIC         'QUARANTINE',
# MAGIC         'Policy ID must be available',
# MAGIC         true
# MAGIC     ),
# MAGIC
# MAGIC     (
# MAGIC         'DQ005',
# MAGIC         'policy',
# MAGIC         'insurance_dev.bronze.policy_raw',
# MAGIC         'monthly_premium',
# MAGIC         'RANGE',
# MAGIC         'try_cast(monthly_premium AS DECIMAL(18,2)) >= 0',
# MAGIC         'HIGH',
# MAGIC         'QUARANTINE',
# MAGIC         'Monthly premium must be non-negative',
# MAGIC         true
# MAGIC     )
# MAGIC
# MAGIC     AS s(
# MAGIC         rule_id,
# MAGIC         dataset_name,
# MAGIC         target_table,
# MAGIC         column_name,
# MAGIC         rule_type,
# MAGIC         rule_expression,
# MAGIC         severity,
# MAGIC         failure_action,
# MAGIC         description,
# MAGIC         is_active
# MAGIC     )
# MAGIC
# MAGIC ) AS s
# MAGIC
# MAGIC ON t.rule_id = s.rule_id
# MAGIC
# MAGIC WHEN MATCHED THEN UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 14.5 – Verify registered rules

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     rule_id,
# MAGIC     dataset_name,
# MAGIC     column_name,
# MAGIC     rule_type,
# MAGIC     severity,
# MAGIC     failure_action,
# MAGIC     is_active
# MAGIC FROM insurance_dev.operations.dq_rules;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 14.6 – Create results table

# COMMAND ----------

# MAGIC %md
# MAGIC Step 14.7 – Read active rules

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    expr,
    count,
    when,
    coalesce,
    lit
)

import uuid

from datetime import datetime, timezone

# COMMAND ----------

rules = (

    spark.table(
        "insurance_dev.operations.dq_rules"
    )

    .filter(col("is_active") == True)

    .collect()
)

print("Total Active Rules:", len(rules))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 14.8 – Create reusable validation function

# COMMAND ----------

def execute_dq_rule(df, rule):

    valid_condition = coalesce(

        expr(rule.rule_expression),

        lit(False)

    )

    result = df.agg(

        count("*").alias("total_records"),

        count(
            when(valid_condition, 1)
        ).alias("passed_records"),

        count(
            when(~valid_condition, 1)
        ).alias("failed_records")

    ).first()

    total = result["total_records"]

    passed = result["passed_records"]

    failed = result["failed_records"]

    quality_percentage = (

        round(passed * 100.0 / total, 2)

        if total > 0

        else None

    )

    return total, passed, failed, quality_percentage

# COMMAND ----------

# MAGIC %md
# MAGIC Step 14.9 – Execute rules dynamically

# COMMAND ----------

run_id = str(uuid.uuid4())

dq_results = []

failed_rule_executions = []

table_cache = {}

# COMMAND ----------

for rule in rules:

    total = None
    passed = None
    failed = None
    quality = None
    error_message = None

    try:

        if rule.target_table not in table_cache:

            table_cache[rule.target_table] = (
                spark.table(rule.target_table)
            )

        df = table_cache[rule.target_table]

        total, passed, failed, quality = (
            execute_dq_rule(df, rule)
        )

        status = "SUCCESS"

    except Exception as e:

        status = "FAILED"

        error_message = str(e)

        failed_rule_executions.append(
            rule.rule_id
        )

    dq_results.append((

        run_id,
        rule.rule_id,
        rule.dataset_name,
        rule.column_name,
        rule.rule_type,
        total,
        passed,
        failed,
        quality,
        rule.severity,
        rule.failure_action,
        status,
        error_message,
        datetime.now(timezone.utc)

    ))

    print(
        rule.rule_id,
        rule.dataset_name,
        status,
        "Invalid Records:",
        failed
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 14.10 – Create result DataFrame

# COMMAND ----------

# DBTITLE 1,Step 14.10 – Create result DataFrame
result_table = (
    "insurance_dev.operations.dq_results"
)

result_schema = spark.table(
    result_table
).schema

result_df = spark.createDataFrame(

    dq_results,

    schema=result_schema

)

display(result_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 14.11 – Write results into Delta table

# COMMAND ----------

(
    result_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(result_table)
)

# COMMAND ----------

if failed_rule_executions:

    raise RuntimeError(
        f"Failed rule executions: {failed_rule_executions}"
    )

else:

    print("All DQ rules executed successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 14.12 – Verify latest results

# COMMAND ----------

display(

    spark.table(result_table)

    .filter(col("run_id") == run_id)

    .select(

        "rule_id",
        "dataset_name",
        "column_name",
        "total_records",
        "passed_records",
        "failed_records",
        "quality_percentage",
        "execution_status"

    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Test dynamic rule management

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC UPDATE insurance_dev.operations.dq_rules
# MAGIC
# MAGIC SET is_active = true
# MAGIC
# MAGIC WHERE rule_id = 'DQ003';

# COMMAND ----------

# MAGIC %md
# MAGIC 1	Quarantine management
# MAGIC 2	Metadata-driven validation
# MAGIC 3	Dynamic SQL expressions
# MAGIC 4	Array data type
# MAGIC 5	Struct data type
# MAGIC 6	Array of Struct
# MAGIC 7	Higher-order filter function
# MAGIC 8	EXPLODE
# MAGIC 9	Multiple rule failure handling
# MAGIC 10	Severity-based validation
# MAGIC 11	Warning vs rejection
# MAGIC 12	Valid and invalid record separation
# MAGIC 13	Source-to-target reconciliation
# MAGIC 14	Reusable processing framework
# MAGIC 15	Quarantine audit
# MAGIC 16	Full-load rerun handling
# MAGIC 17	Recovery lifecycle design