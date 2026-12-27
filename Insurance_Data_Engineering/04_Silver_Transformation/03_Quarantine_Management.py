# Databricks notebook source
# MAGIC %md
# MAGIC Step 15.1 – Import required libraries

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    lit,
    expr,
    when,
    coalesce,
    struct,
    array,
    filter,
    size,
    current_timestamp,
    count
)

import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15.2 – Define project configurations

# COMMAND ----------

rules_table = (
    "insurance_dev.operations.dq_rules"
)

source_table = (
    "insurance_dev.bronze.customer_raw"
)

valid_target = (
    "insurance_dev.silver.customer_validated"
)

quarantine_target = (
    "insurance_dev.quarantine.customer_rejected"
)

dataset_name = "customer"

run_id = str(uuid.uuid4())

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15.3 – Read Bronze data

# COMMAND ----------

bronze_df = spark.table(source_table)

display(bronze_df)

print("Bronze Count:", bronze_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15.4 – Read active validation rules

# COMMAND ----------

rules = (
    spark.table(rules_table)

    .filter(
        (col("dataset_name") == dataset_name) &
        (col("target_table") == source_table) &
        (col("is_active") == True)
    )

    .orderBy("rule_id")

    .collect()
)

if not rules:
    raise RuntimeError(
        f"No active DQ rules for {dataset_name}"
    )

print("Active Rules:", len(rules))

# COMMAND ----------

for rule in rules:

    print(
        rule.rule_id,
        rule.rule_expression,
        rule.failure_action
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15.5 – Create reusable validation function

# COMMAND ----------

def apply_dq_rules(df, rules, run_id):

    if not rules:
        raise ValueError("No active rules available")

    failed_rule_expressions = []

    for rule in rules:

        if rule.failure_action not in (
            "QUARANTINE", "WARN"
        ):
            raise ValueError(
                f"Unsupported action: {rule.failure_action}"
            )

        valid_condition = coalesce(
            expr(rule.rule_expression),
            lit(False)
        )

        failed_rule = when(

            ~valid_condition,

            struct(

                lit(rule.rule_id)
                .alias("rule_id"),

                lit(rule.column_name)
                .alias("column_name"),

                lit(rule.severity)
                .alias("severity"),

                lit(rule.failure_action)
                .alias("failure_action"),

                lit(rule.description)
                .alias("rejection_reason")

            )
        )

        failed_rule_expressions.append(
            failed_rule
        )

    validated_df = (

        df

        .withColumn(
            "_dq_failed_rules",

            filter(
                array(*failed_rule_expressions),
                lambda x: x.isNotNull()
            )
        )

        .withColumn(
            "_dq_failed_rule_count",
            size(col("_dq_failed_rules"))
        )

        .withColumn(
            "_dq_rejection_count",

            size(
                filter(
                    col("_dq_failed_rules"),

                    lambda x:
                    x["failure_action"] == "QUARANTINE"
                )
            )
        )

        .withColumn(
            "_dq_status",

            when(
                col("_dq_rejection_count") > 0,
                lit("INVALID")
            )

            .when(
                col("_dq_failed_rule_count") > 0,
                lit("WARNING")
            )

            .otherwise(lit("VALID"))
        )

        .withColumn(
            "_dq_run_id",
            lit(run_id)
        )

        .withColumn(
            "_dq_timestamp",
            current_timestamp()
        )
    )

    return validated_df

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15.6 – Understand internal working

# COMMAND ----------

[
    {
        "rule_id": "DQ001",
        "column_name": "customer_id",
        "severity": "CRITICAL",
        "failure_action": "QUARANTINE",
        "rejection_reason": "Customer ID must be available"
    },
    {
        "rule_id": "DQ002",
        "column_name": "customer_name",
        "severity": "HIGH",
        "failure_action": "QUARANTINE",
        "rejection_reason": "Customer name must be available"
    }
]

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15.7 – Execute validation function

# COMMAND ----------

validated_df = apply_dq_rules(
    bronze_df,
    rules,
    run_id
)

# COMMAND ----------

display(
    validated_df.select(
        "customer_id",
        "customer_name",
        "date_of_birth",
        "_dq_failed_rules",
        "_dq_failed_rule_count",
        "_dq_rejection_count",
        "_dq_status"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15.8 – Create valid DataFrame

# COMMAND ----------

valid_df = validated_df.filter(
    col("_dq_status").isin(
        "VALID",
        "WARNING"
    )
)

# COMMAND ----------

display(valid_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15.9 – Create invalid DataFrame

# COMMAND ----------

invalid_df = (

    validated_df

    .filter(
        col("_dq_status") == "INVALID"
    )

    .withColumn(
        "_quarantine_status",
        lit("PENDING")
    )

    .withColumn(
        "_quarantine_timestamp",
        current_timestamp()
    )

    .withColumn(
        "_reprocessed_timestamp",
        lit(None).cast("timestamp")
    )
)

# COMMAND ----------

display(invalid_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15.11 – Verify record counts

# COMMAND ----------

source_count = bronze_df.count()

valid_count = valid_df.count()

invalid_count = invalid_df.count()

print("Source Count:", source_count)

print("Valid Count:", valid_count)

print("Invalid Count:", invalid_count)

if source_count == valid_count + invalid_count:

    print("Reconciliation: SUCCESS")

else:

    raise RuntimeError(
        "Source and target count mismatch"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15.12 – Write valid records into Silver staging

# COMMAND ----------

(
    valid_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(valid_target)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15.13 – Write invalid records into Quarantine

# COMMAND ----------

(
    invalid_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(quarantine_target)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15.14 – Verify Silver staging

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM insurance_dev.silver.customer_validated;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15.15 – Verify Quarantine table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     date_of_birth,
# MAGIC     _dq_failed_rules,
# MAGIC     _dq_failed_rule_count,
# MAGIC     _quarantine_status,
# MAGIC     _quarantine_timestamp
# MAGIC
# MAGIC FROM insurance_dev.quarantine.customer_rejected;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15.16 – Generate rejection reason report

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     rule.rule_id,
# MAGIC     rule.column_name,
# MAGIC     rule.rejection_reason,
# MAGIC     COUNT(*) AS failed_records
# MAGIC
# MAGIC FROM insurance_dev.quarantine.customer_rejected
# MAGIC
# MAGIC LATERAL VIEW EXPLODE(
# MAGIC     _dq_failed_rules
# MAGIC ) exploded_rules AS rule
# MAGIC
# MAGIC WHERE rule.failure_action = 'QUARANTINE'
# MAGIC
# MAGIC GROUP BY
# MAGIC     rule.rule_id,
# MAGIC     rule.column_name,
# MAGIC     rule.rejection_reason
# MAGIC
# MAGIC ORDER BY failed_records DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15.17 – Create reusable processing function

# COMMAND ----------

def process_dataset(dataset_name):

    source_table = (
        f"insurance_dev.bronze.{dataset_name}_raw"
    )

    valid_target = (
        f"insurance_dev.silver.{dataset_name}_validated"
    )

    quarantine_target = (
        f"insurance_dev.quarantine.{dataset_name}_rejected"
    )

    run_id = str(uuid.uuid4())

    df = spark.table(source_table)

    rules = (

        spark.table(rules_table)

        .filter(
            (col("dataset_name") == dataset_name) &
            (col("target_table") == source_table) &
            (col("is_active") == True)
        )

        .orderBy("rule_id")

        .collect()
    )

    if not rules:

        raise RuntimeError(
            f"No active rules for {dataset_name}"
        )

    validated_df = apply_dq_rules(
        df,
        rules,
        run_id
    )

    valid_df = validated_df.filter(
        col("_dq_status").isin(
            "VALID",
            "WARNING"
        )
    )

    invalid_df = (

        validated_df

        .filter(
            col("_dq_status") == "INVALID"
        )

        .withColumn(
            "_quarantine_status",
            lit("PENDING")
        )

        .withColumn(
            "_quarantine_timestamp",
            current_timestamp()
        )

        .withColumn(
            "_reprocessed_timestamp",
            lit(None).cast("timestamp")
        )
    )

    source_count = df.count()

    valid_count = valid_df.count()

    invalid_count = invalid_df.count()

    if source_count != valid_count + invalid_count:

        raise RuntimeError(
            f"Reconciliation failed: {dataset_name}"
        )

    (
        valid_df.write

        .format("delta")

        .mode("overwrite")

        .saveAsTable(valid_target)
    )

    (
        invalid_df.write

        .format("delta")

        .mode("overwrite")

        .saveAsTable(quarantine_target)
    )

    stored_valid = spark.table(valid_target).count()

    stored_invalid = spark.table(quarantine_target).count()

    if (
        stored_valid != valid_count or
        stored_invalid != invalid_count
    ):
        raise RuntimeError(
            f"Target verification failed: {dataset_name}"
        )

    return (

        run_id,
        dataset_name,
        source_count,
        stored_valid,
        stored_invalid,
        "SUCCESS"

    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15.18 – Execute Customer and Policy dynamically

# COMMAND ----------

datasets = [
    "customer",
    "policy"
]

results = []

for dataset in datasets:

    result = process_dataset(dataset)

    results.append(result)

    print(
        dataset,
        "Processing Completed"
    )

# COMMAND ----------

summary_schema = """
    run_id STRING,
    dataset_name STRING,
    source_count LONG,
    valid_count LONG,
    invalid_count LONG,
    reconciliation_status STRING
"""

summary_df = spark.createDataFrame(
    results,
    schema=summary_schema
)

display(summary_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15.19 – Create audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.quarantine_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC     dataset_name STRING,
# MAGIC     source_count BIGINT,
# MAGIC     valid_count BIGINT,
# MAGIC     invalid_count BIGINT,
# MAGIC     reconciliation_status STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15.20 – Store execution summary

# COMMAND ----------

audit_df = summary_df.withColumn(
    "execution_timestamp",
    current_timestamp()
)

(
    audit_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(
        "insurance_dev.operations.quarantine_audit"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Step 15 – Final output verification

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN insurance_dev.silver;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 2 – Quarantine tables

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN insurance_dev.quarantine;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 3 – Final execution summary

# COMMAND ----------

display(summary_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Output 4 – Verify quarantine audit

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM insurance_dev.operations.quarantine_audit
# MAGIC ORDER BY execution_timestamp DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Create quarantine notebook
# MAGIC [ ] Import required libraries
# MAGIC [ ] Read Customer Bronze table
# MAGIC [ ] Read active DQ rules
# MAGIC [ ] Create reusable validation function
# MAGIC [ ] Generate multiple rejection reasons
# MAGIC [ ] Separate valid records
# MAGIC [ ] Separate invalid records
# MAGIC [ ] Add quarantine metadata
# MAGIC [ ] Perform reconciliation
# MAGIC [ ] Write Silver staging table
# MAGIC [ ] Write Quarantine table
# MAGIC [ ] Generate rejection reason report
# MAGIC [ ] Create reusable dataset processing function
# MAGIC [ ] Execute Customer and Policy
# MAGIC [ ] Create quarantine audit table
# MAGIC [ ] Store audit results
# MAGIC [ ] Verify final output