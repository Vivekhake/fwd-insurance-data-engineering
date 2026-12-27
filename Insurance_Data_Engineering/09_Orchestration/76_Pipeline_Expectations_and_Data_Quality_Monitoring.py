# Databricks notebook source
# MAGIC %md
# MAGIC 2. What are pipeline expectations?

# COMMAND ----------

from pyspark import pipelines as dp

@dp.expect(
    "valid_payment_id",
    "payment_id IS NOT NULL"
)
def premium_payments():
    return spark.read.table(
        "insurance_dev.bronze.premium_details_raw"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 3. Understand the three actions with FWD examples

# COMMAND ----------

# MAGIC %md
# MAGIC A. Warn – keep the record
# MAGIC
# MAGIC Monitoring

# COMMAND ----------

@dp.expect(
    "valid_currency",
    "currency IS NOT NULL"
)

# COMMAND ----------

# MAGIC %md
# MAGIC B. Drop – remove the record
# MAGIC
# MAGIC Data protection

# COMMAND ----------

@dp.expect_or_drop(
    "valid_payment_id",
    "payment_id IS NOT NULL"
)

# COMMAND ----------

# MAGIC %md
# MAGIC C. Fail – stop the update
# MAGIC
# MAGIC Critical validation

# COMMAND ----------

@dp.expect_or_fail(
    "valid_policy_id",
    "policy_id IS NOT NULL"
)

# COMMAND ----------

# MAGIC %md
# MAGIC 4. Create reusable data quality rules

# COMMAND ----------

from pyspark import pipelines as dp
from pyspark.sql import functions as F

premium_rules = {
    "valid_payment_id": "payment_id IS NOT NULL",
    "valid_policy_id": "policy_id IS NOT NULL",
    "valid_amount": "amount IS NOT NULL AND amount >= 0",
    "valid_currency": "currency IS NOT NULL AND TRIM(currency) <> ''",
    "valid_payment_date": """
        payment_date IS NOT NULL
        AND TRY_CAST(payment_date AS DATE) IS NOT NULL
    """
}

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Practical implementation – Silver with data quality rules

# COMMAND ----------

@dp.materialized_view(
    name="insurance_dev.silver.fwd_premium_silver_dq_demo",
    comment="FWD premium Silver dataset with data quality expectations"
)
@dp.expect_all_or_drop(premium_rules)
def fwd_premium_silver_dq_demo():

    bronze_df = spark.read.table(
        "insurance_dev.bronze.premium_details_raw"
    )

    silver_df = (
        bronze_df
        .select(
            "payment_id",
            "policy_id",
            "schedule_id",
            "amount",
            "currency",
            "payment_date",
            "updated_at",
            "_source_system",
            "_source_file",
            "_ingestion_timestamp",
            "_ingestion_date",
            "_batch_id",
            "_load_type"
        )
        .withColumn(
            "currency",
            F.upper(F.trim(F.col("currency")))
        )
    )

    return silver_df

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Practical implementation – quarantine invalid records

# COMMAND ----------

@dp.materialized_view(
    name="insurance_dev.quarantine.fwd_premium_invalid_dq_demo",
    comment="Invalid FWD premium records retained for investigation"
)
def fwd_premium_invalid_dq_demo():

    bronze_df = spark.read.table(
        "insurance_dev.bronze.premium_details_raw"
    )

    invalid_condition = """
        payment_id IS NULL
        OR policy_id IS NULL
        OR amount IS NULL
        OR amount < 0
        OR currency IS NULL
        OR TRIM(currency) = ''
        OR payment_date IS NULL
        OR TRY_CAST(payment_date AS DATE) IS NULL
    """

    quarantine_df = (
        bronze_df
        .filter(F.expr(invalid_condition))
        .withColumn(
            "quarantine_reason",
            F.concat_ws(
                ", ",
                F.when(
                    F.col("payment_id").isNull(),
                    F.lit("MISSING_PAYMENT_ID")
                ),
                F.when(
                    F.col("policy_id").isNull(),
                    F.lit("MISSING_POLICY_ID")
                ),
                F.when(
                    F.col("amount").isNull(),
                    F.lit("MISSING_AMOUNT")
                ),
                F.when(
                    F.col("amount") < 0,
                    F.lit("NEGATIVE_AMOUNT")
                ),
                F.when(
                    F.col("currency").isNull()
                    | (F.trim(F.col("currency")) == ""),
                    F.lit("INVALID_CURRENCY")
                ),
                F.when(
                    F.col("payment_date").isNull()
                    | F.expr(
                        "TRY_CAST(payment_date AS DATE) IS NULL"
                    ),
                    F.lit("INVALID_PAYMENT_DATE")
                )
            )
        )
        .withColumn(
            "quarantine_timestamp",
            F.current_timestamp()
        )
    )

    return quarantine_df

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Practical implementation – warning-based monitoring

# COMMAND ----------

@dp.materialized_view(
    name="insurance_dev.operations.fwd_premium_warning_demo",
    comment="Premium records retained with quality warnings"
)
@dp.expect(
    "valid_currency_warning",
    "currency IS NOT NULL AND TRIM(currency) <> ''"
)
@dp.expect(
    "valid_amount_warning",
    "amount IS NOT NULL AND amount >= 0"
)
def fwd_premium_warning_demo():

    return spark.read.table(
        "insurance_dev.bronze.premium_details_raw"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Practical implementation – critical failure validation

# COMMAND ----------

@dp.materialized_view(
    name="insurance_dev.operations.fwd_premium_critical_demo",
    comment="Critical FWD premium validation practice"
)
@dp.expect_or_fail(
    "critical_policy_id",
    "policy_id IS NOT NULL"
)
def fwd_premium_critical_demo():

    return spark.read.table(
        "insurance_dev.bronze.premium_details_raw"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 9. How to monitor expectations in Databricks UI
# MAGIC After saving your source and running a pipeline update:
# MAGIC
# MAGIC 9.1. Open Jobs & Pipelines.
# MAGIC
# MAGIC 9.2. Select fwd_insurance_step75_sdp_demo if you are using the same pipeline created in Step 75.
# MAGIC
# MAGIC 9.3. Open the pipeline details.
# MAGIC
# MAGIC 9.4. Go to the Tables tab.
# MAGIC
# MAGIC 9.5. Find your Silver dataset.
# MAGIC
# MAGIC 9.6. Open its data quality or expectations details.
# MAGIC
# MAGIC 9.7. Check passed records, failed records and dropped records.

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Monitor expectation metrics using the event log

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM event_log('<YOUR_PIPELINE_ID>')
# MAGIC WHERE event_type = 'flow_progress'
# MAGIC ORDER BY timestamp DESC
# MAGIC LIMIT 100;

# COMMAND ----------

# MAGIC %md
# MAGIC 10.1 Extract failed and passed expectation counts

# COMMAND ----------

WITH expectation_data AS (
    SELECT
        EXPLODE(
            FROM_JSON(
                details:flow_progress:data_quality:expectations,
                'ARRAY<STRUCT<
                    name: STRING,
                    dataset: STRING,
                    passed_records: BIGINT,
                    failed_records: BIGINT
                >>'
            )
        ) AS expectation
    FROM event_log('<YOUR_PIPELINE_ID>')
    WHERE event_type = 'flow_progress'
)

SELECT
    expectation.dataset,
    expectation.name AS expectation_name,
    SUM(expectation.passed_records) AS passed_records,
    SUM(expectation.failed_records) AS failed_records
FROM expectation_data
GROUP BY
    expectation.dataset,
    expectation.name
ORDER BY failed_records DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC 10.2 Check dropped records

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     timestamp,
# MAGIC     origin.flow_name,
# MAGIC     details:flow_progress.data_quality.dropped_records
# MAGIC         AS dropped_records
# MAGIC FROM event_log('<YOUR_PIPELINE_ID>')
# MAGIC WHERE event_type = 'flow_progress'
# MAGIC ORDER BY timestamp DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Create a data quality dashboard

# COMMAND ----------

SELECT
    (SELECT COUNT(*)
     FROM insurance_dev.bronze.premium_details_raw)
        AS total_records,

    (SELECT COUNT(*)
     FROM insurance_dev.silver.fwd_premium_silver_dq_demo)
        AS valid_records,

    (SELECT COUNT(*)
     FROM insurance_dev.quarantine.fwd_premium_invalid_dq_demo)
        AS quarantine_records;

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Advanced validation – duplicate payment IDs

# COMMAND ----------

@dp.materialized_view(
    name="insurance_dev.operations.fwd_duplicate_payment_demo",
    comment="Duplicate payment identifier monitoring"
)
def fwd_duplicate_payment_demo():

    bronze_df = spark.read.table(
        "insurance_dev.bronze.premium_details_raw"
    )

    duplicate_df = (
        bronze_df
        .groupBy("payment_id")
        .agg(
            F.count("*").alias("duplicate_count")
        )
        .filter(
            (F.col("payment_id").isNotNull())
            & (F.col("duplicate_count") > 1)
        )
    )

    return duplicate_df