# Databricks notebook source
# MAGIC %md
# MAGIC Step 18.1 – Import required libraries

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    lit,
    trim,
    current_timestamp,
    count
)

import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 18.2 – Read Customer and Policy tables

# COMMAND ----------

customer_df = spark.table(
    "insurance_dev.silver.customer_deduplicated"
)

policy_df = spark.table(
    "insurance_dev.silver.policy_cleaned"
)

print("Customer Count:", customer_df.count())

print("Policy Count:", policy_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Step 18.3 – Prepare Customer reference keys

# COMMAND ----------

customer_keys = (

    customer_df

    .select("customer_id")

    .filter(
        col("customer_id").isNotNull() &
        (trim(col("customer_id")) != "")
    )

    .distinct()
)

display(customer_keys)

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Identify invalid and valid policies
# MAGIC Step 18.4 – Identify invalid policies using Left Anti Join

# COMMAND ----------

invalid_policy_df = policy_df.join(

    customer_keys,

    on="customer_id",

    how="left_anti"
)

display(invalid_policy_df)

# COMMAND ----------

print(
    "Invalid Policy Count:",
    invalid_policy_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 18.5 – Identify valid policies using Left Semi Join

# COMMAND ----------

valid_policy_df = policy_df.join(

    customer_keys,

    on="customer_id",

    how="left_semi"
)

display(valid_policy_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Add rejection metadata
# MAGIC Step 18.6 – Prepare invalid records

# COMMAND ----------

run_id = str(uuid.uuid4())

invalid_policy_df = (

    invalid_policy_df

    .withColumn(
        "_ri_rule_id",
        lit("RI001")
    )

    .withColumn(
        "_ri_status",
        lit("INVALID")
    )

    .withColumn(
        "_reference_table",
        lit(
            "insurance_dev.silver.customer_deduplicated"
        )
    )

    .withColumn(
        "_reference_column",
        lit("customer_id")
    )

    .withColumn(
        "_rejection_reason",
        lit("Customer ID not found in Customer master")
    )

    .withColumn(
        "_quarantine_status",
        lit("PENDING")
    )

    .withColumn(
        "_ri_run_id",
        lit(run_id)
    )

    .withColumn(
        "_ri_timestamp",
        current_timestamp()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 18.7 – Prepare valid records

# COMMAND ----------

valid_policy_df = (

    valid_policy_df

    .withColumn(
        "_ri_status",
        lit("VALID")
    )

    .withColumn(
        "_ri_run_id",
        lit(run_id)
    )

    .withColumn(
        "_ri_timestamp",
        current_timestamp()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Source-to-target reconciliation
# MAGIC Step 18.8 – Validate record counts

# COMMAND ----------

source_count = policy_df.count()

valid_count = valid_policy_df.count()

invalid_count = invalid_policy_df.count()

print("Source Count:", source_count)

print("Valid Count:", valid_count)

print("Invalid Count:", invalid_count)

if source_count != valid_count + invalid_count:

    raise RuntimeError(
        "Referential integrity reconciliation failed"
    )

else:

    print("Reconciliation: SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Write data into Delta tables
# MAGIC Step 18.9 – Store valid policies

# COMMAND ----------

(
    valid_policy_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(
        "insurance_dev.silver.policy_ri_validated"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 18.10 – Store invalid policies

# COMMAND ----------

(
    invalid_policy_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(
        "insurance_dev.quarantine.policy_ri_rejected"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 15 already created:
# MAGIC
# MAGIC insurance_dev.quarantine.policy_rejected

# COMMAND ----------

# MAGIC %md
# MAGIC Step 18 creates:
# MAGIC
# MAGIC insurance_dev.quarantine.policy_ri_rejected

# COMMAND ----------

# MAGIC %md
# MAGIC Step 18.11 – Identify project relationships

# COMMAND ----------

# MAGIC %md
# MAGIC Step 18.12 – Create reusable validation function

# COMMAND ----------

def validate_referential_integrity(
    child_df,
    parent_df,
    child_key,
    parent_key
):

    if child_key not in child_df.columns:

        raise ValueError(
            f"Missing child key: {child_key}"
        )

    if parent_key not in parent_df.columns:

        raise ValueError(
            f"Missing parent key: {parent_key}"
        )

    parent_keys = (

        parent_df

        .select(
            col(parent_key).alias(child_key)
        )

        .filter(
            col(child_key).isNotNull() &
            (trim(col(child_key)) != "")
        )

        .distinct()
    )

    valid_df = child_df.join(

        parent_keys,

        on=child_key,

        how="left_semi"
    )

    invalid_df = child_df.join(

        parent_keys,

        on=child_key,

        how="left_anti"
    )

    return valid_df, invalid_df

# COMMAND ----------

# MAGIC %md
# MAGIC Step 18.13 – Execute reusable function

# COMMAND ----------

valid_df, invalid_df = (
    validate_referential_integrity(

        child_df=policy_df,

        parent_df=customer_df,

        child_key="customer_id",

        parent_key="customer_id"
    )
)

display(valid_df)

display(invalid_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Maintain Referential Integrity audit
# MAGIC Step 18.14 – Create audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.referential_integrity_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC     rule_id STRING,
# MAGIC     child_table STRING,
# MAGIC     parent_table STRING,
# MAGIC     relationship_key STRING,
# MAGIC     source_count BIGINT,
# MAGIC     valid_count BIGINT,
# MAGIC     invalid_count BIGINT,
# MAGIC     processing_status STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 18.15 – Verify stored counts and save audit

# COMMAND ----------

stored_valid = spark.table(
    "insurance_dev.silver.policy_ri_validated"
).count()

stored_invalid = spark.table(
    "insurance_dev.quarantine.policy_ri_rejected"
).count()

if (
    stored_valid != valid_count or
    stored_invalid != invalid_count
):

    raise RuntimeError(
        "Stored record count mismatch"
    )

# COMMAND ----------

audit_data = [

    (
        run_id,
        "RI001",
        "policy_cleaned",
        "customer_deduplicated",
        "customer_id",
        source_count,
        stored_valid,
        stored_invalid,
        "SUCCESS"
    )
]

audit_schema = """
    run_id STRING,
    rule_id STRING,
    child_table STRING,
    parent_table STRING,
    relationship_key STRING,
    source_count LONG,
    valid_count LONG,
    invalid_count LONG,
    processing_status STRING
"""

audit_df = spark.createDataFrame(

    audit_data,

    schema=audit_schema

).withColumn(

    "execution_timestamp",

    current_timestamp()
)

# COMMAND ----------

(
    audit_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(
        "insurance_dev.operations.referential_integrity_audit"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 14. Step 18 – Final output verification
# MAGIC Output 1 – Verify valid records

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     policy_id,
# MAGIC     customer_id,
# MAGIC     _ri_status
# MAGIC
# MAGIC FROM insurance_dev.silver.policy_ri_validated;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 2 – Verify invalid records

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     policy_id,
# MAGIC     customer_id,
# MAGIC     _rejection_reason,
# MAGIC     _quarantine_status
# MAGIC
# MAGIC FROM insurance_dev.quarantine.policy_ri_rejected;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 3 – Verify no unmatched records remain in valid table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT COUNT(*) AS remaining_orphan_records
# MAGIC
# MAGIC FROM insurance_dev.silver.policy_ri_validated p
# MAGIC
# MAGIC LEFT ANTI JOIN
# MAGIC insurance_dev.silver.customer_deduplicated c
# MAGIC
# MAGIC ON p.customer_id = c.customer_id;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 4 – Final execution summary

# COMMAND ----------

display(audit_df)