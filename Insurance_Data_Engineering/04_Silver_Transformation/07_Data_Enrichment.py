# Databricks notebook source
# MAGIC %md
# MAGIC Step 19.1 – Import required libraries

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    trim,
    initcap,
    lit,
    when,
    broadcast,
    current_timestamp
)

import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 19.2 – Read required tables

# COMMAND ----------

policy_df = spark.table(
    "insurance_dev.silver.policy_ri_validated"
)

customer_df = spark.table(
    "insurance_dev.silver.customer_deduplicated"
)

product_df = spark.table(
    "insurance_dev.bronze.insurance_product_raw"
)

agent_df = spark.table(
    "insurance_dev.bronze.agent_raw"
)

# COMMAND ----------

policy_df.printSchema()
customer_df.printSchema()
product_df.printSchema()
agent_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Prepare reference datasets
# MAGIC Step 19.3 – Select required Customer columns

# COMMAND ----------

customer_ref = customer_df.select(

    "customer_id",

    "customer_name",

    col("region").alias("customer_region")

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 19.4 – Prepare Product reference data

# COMMAND ----------

product_ref = (

    product_df

    .select(

        trim(col("product_id"))
        .alias("product_id"),

        trim(col("product_name"))
        .alias("product_name")

    )

    .filter(

        col("product_id").isNotNull() &

        (col("product_id") != "")

    )

    .distinct()

)

display(product_ref)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 19.5 – Prepare Agent reference data

# COMMAND ----------

agent_ref = (

    agent_df

    .select(

        trim(col("agent_id"))
        .alias("agent_id"),

        initcap(trim(col("agent_name")))
        .alias("agent_name")

    )

    .filter(

        col("agent_id").isNotNull() &

        (col("agent_id") != "")

    )

    .distinct()

)

display(agent_ref)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 19.6 – Validate reference key uniqueness

# COMMAND ----------

def validate_unique_key(df, key):

    invalid_keys = (

        df.filter(

            col(key).isNull() |

            (trim(col(key)) == "")

        )

        .limit(1)

        .count()
    )

    if invalid_keys:

        raise RuntimeError(
            f"Invalid reference key: {key}"
        )

    duplicates = (

        df.groupBy(key)

        .count()

        .filter(col("count") > 1)

    )

    if duplicates.limit(1).count() > 0:

        display(duplicates)

        raise RuntimeError(
            f"Duplicate reference keys: {key}"
        )

    print(f"{key}: Validation SUCCESS")

# COMMAND ----------

validate_unique_key(
    customer_ref,
    "customer_id"
)

validate_unique_key(
    product_ref,
    "product_id"
)

validate_unique_key(
    agent_ref,
    "agent_id"
)

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Implement multiple joins
# MAGIC Step 19.7 – Policy and Customer join

# COMMAND ----------

policy_customer_df = (

    policy_df

    .join(

        customer_ref,

        on="customer_id",

        how="left"

    )

)

display(policy_customer_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 19.8 – Join Product information

# COMMAND ----------

policy_product_df = (

    policy_customer_df

    .join(

        product_ref,

        on="product_id",

        how="left"

    )

)

display(policy_product_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 19.9 – Join Agent information

# COMMAND ----------

policy_enriched_df = (

    policy_product_df

    .join(

        agent_ref,

        on="agent_id",

        how="left"

    )

)

display(policy_enriched_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Join performance optimization
# MAGIC Step 19.10 – Implement Broadcast Join

# COMMAND ----------

policy_enriched_df = (

    policy_df

    .join(

        customer_ref,

        on="customer_id",

        how="left"

    )

    .join(

        broadcast(product_ref),

        on="product_id",

        how="left"

    )

    .join(

        broadcast(agent_ref),

        on="agent_id",

        how="left"

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 19.11 – Verify execution plan

# COMMAND ----------

policy_enriched_df.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Handle missing reference information
# MAGIC Step 19.12 – Add enrichment status

# COMMAND ----------

policy_enriched_df = (

    policy_enriched_df

    .withColumn(

        "_enrichment_status",

        when(

            col("customer_name").isNull() |

            col("product_name").isNull() |

            col("agent_name").isNull(),

            lit("INCOMPLETE")

        )

        .otherwise(
            lit("COMPLETE")
        )

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Create reusable join framework
# MAGIC Step 19.13 – Create join configuration

# COMMAND ----------

join_config = [

    {
        "reference_df": customer_ref,
        "join_key": "customer_id",
        "join_type": "left",
        "broadcast_enabled": False
    },

    {
        "reference_df": product_ref,
        "join_key": "product_id",
        "join_type": "left",
        "broadcast_enabled": True
    },

    {
        "reference_df": agent_ref,
        "join_key": "agent_id",
        "join_type": "left",
        "broadcast_enabled": True
    }

]

# COMMAND ----------

# MAGIC %md
# MAGIC Step 19.14 – Create reusable enrichment function

# COMMAND ----------

def enrich_dataset(source_df, join_config):

    result_df = source_df

    for config in join_config:

        reference_df = config["reference_df"]

        join_key = config["join_key"]

        join_type = config["join_type"]

        validate_unique_key(
            reference_df,
            join_key
        )

        if config["broadcast_enabled"]:

            reference_df = broadcast(
                reference_df
            )

        result_df = result_df.join(

            reference_df,

            on=join_key,

            how=join_type

        )

    return result_df

# COMMAND ----------

# MAGIC %md
# MAGIC Step 19.15 – Execute reusable function

# COMMAND ----------

policy_enriched_df = enrich_dataset(

    policy_df,

    join_config

)

# COMMAND ----------

run_id = str(uuid.uuid4())

policy_enriched_df = (

    policy_enriched_df

    .withColumn(

        "_enrichment_status",

        when(

            col("customer_name").isNull() |

            col("product_name").isNull() |

            col("agent_name").isNull(),

            lit("INCOMPLETE")

        ).otherwise(lit("COMPLETE"))

    )

    .withColumn(
        "_enrichment_run_id",
        lit(run_id)
    )

    .withColumn(
        "_enrichment_timestamp",
        current_timestamp()
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Source-to-target reconciliation
# MAGIC Step 19.16 – Validate record counts

# COMMAND ----------

source_count = policy_df.count()

enriched_count = policy_enriched_df.count()

print("Source Count:", source_count)

print("Enriched Count:", enriched_count)

if source_count != enriched_count:

    raise RuntimeError(
        "Join reconciliation failed"
    )

else:

    print("Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 19.17 – Validate financial reconciliation

# COMMAND ----------

from pyspark.sql.functions import sum as spark_sum

source_premium = (

    policy_df

    .agg(spark_sum("monthly_premium"))

    .first()[0]

)

target_premium = (

    policy_enriched_df

    .agg(spark_sum("monthly_premium"))

    .first()[0]

)

if source_premium != target_premium:

    raise RuntimeError(
        "Premium reconciliation failed"
    )

print("Source Premium:", source_premium)

print("Target Premium:", target_premium)

print("Financial Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Store enriched data
# MAGIC Step 19.18 – Write into Silver Delta table

# COMMAND ----------

(
    policy_enriched_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(

        "insurance_dev.silver.policy_enriched"

    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Maintain enrichment audit
# MAGIC Step 19.19 – Create audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.enrichment_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC     dataset_name STRING,
# MAGIC     source_count BIGINT,
# MAGIC     target_count BIGINT,
# MAGIC     complete_count BIGINT,
# MAGIC     incomplete_count BIGINT,
# MAGIC     processing_status STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 19.20 – Generate audit results

# COMMAND ----------

target_df = spark.table(
    "insurance_dev.silver.policy_enriched"
)

target_count = target_df.count()

complete_count = (

    target_df

    .filter(
        col("_enrichment_status") == "COMPLETE"
    )

    .count()

)

incomplete_count = (

    target_df

    .filter(
        col("_enrichment_status") == "INCOMPLETE"
    )

    .count()

)

if (

    source_count != target_count or

    target_count != complete_count + incomplete_count

):

    raise RuntimeError(
        "Final reconciliation failed"
    )

# COMMAND ----------

target_df = spark.table(
    "insurance_dev.silver.policy_enriched"
)

target_count = target_df.count()

complete_count = (

    target_df

    .filter(
        col("_enrichment_status") == "COMPLETE"
    )

    .count()

)

incomplete_count = (

    target_df

    .filter(
        col("_enrichment_status") == "INCOMPLETE"
    )

    .count()

)

if (

    source_count != target_count or

    target_count != complete_count + incomplete_count

):

    raise RuntimeError(
        "Final reconciliation failed"
    )

# COMMAND ----------

audit_data = [

    (
        run_id,
        "policy",
        source_count,
        target_count,
        complete_count,
        incomplete_count,
        "SUCCESS"
    )

]

audit_schema = """
    run_id STRING,
    dataset_name STRING,
    source_count LONG,
    target_count LONG,
    complete_count LONG,
    incomplete_count LONG,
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

(
    audit_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(

        "insurance_dev.operations.enrichment_audit"

    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 14. Step 19 – Final output verification
# MAGIC Output 1 – Verify enriched table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     policy_id,
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     customer_region,
# MAGIC     product_name,
# MAGIC     agent_name,
# MAGIC     monthly_premium,
# MAGIC     _enrichment_status
# MAGIC
# MAGIC FROM insurance_dev.silver.policy_enriched
# MAGIC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 2 – Verify incomplete records

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.silver.policy_enriched
# MAGIC
# MAGIC WHERE _enrichment_status = 'INCOMPLETE';

# COMMAND ----------

# MAGIC %md
# MAGIC Output 3 – Verify audit history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.enrichment_audit
# MAGIC
# MAGIC ORDER BY execution_timestamp DESC;