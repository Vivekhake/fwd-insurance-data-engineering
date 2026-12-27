# Databricks notebook source
# MAGIC %md
# MAGIC Step 21.1 – Import required libraries

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    lit,
    count,
    countDistinct,
    sum as spark_sum,
    avg,
    min as spark_min,
    max as spark_max,
    when,
    round,
    coalesce,
    trim,
    current_timestamp
)

import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 21.2 – Read Silver transformed data

# COMMAND ----------

policy_df = spark.table(
    "insurance_dev.silver.policy_transformed"
)

display(policy_df)

policy_df.printSchema()

print("Source Count:", policy_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Step 21.3 – Validate mandatory columns

# COMMAND ----------

required_columns = [
    "policy_id",
    "customer_region",
    "product_name",
    "agent_id",
    "agent_name",
    "product_id",
    "annual_premium",
    "business_policy_status",
    "remaining_maturity_days",
    "currency",
    "updated_at",
    "_ingestion_timestamp",
    "_reporting_date"
]

missing_columns = [
    c for c in required_columns
    if c not in policy_df.columns
]

if missing_columns:

    raise RuntimeError(
        f"Missing required columns: {missing_columns}"
    )

print("Column Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Validate policy grain
# MAGIC Step 21.4 – Identify duplicate policies

# COMMAND ----------

duplicate_df = (

    policy_df

    .groupBy("policy_id")

    .count()

    .filter(col("count") > 1)

)

display(duplicate_df)

# COMMAND ----------

duplicate_count = duplicate_df.count()

print("Duplicate Policy IDs:", duplicate_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 21.5 – Retrieve latest policy records

# COMMAND ----------

from pyspark.sql.window import Window

from pyspark.sql.functions import row_number

# COMMAND ----------

window_spec = (

    Window

    .partitionBy("policy_id")

    .orderBy(

        col("updated_at").desc_nulls_last(),

        col("_ingestion_timestamp").desc_nulls_last()

    )

)

# COMMAND ----------

policy_base_df = (

    policy_df

    .withColumn(
        "_rn",
        row_number().over(window_spec)
    )

    .filter(col("_rn") == 1)

    .drop("_rn")

)

print("Original Count:", policy_df.count())

print("Unique Policy Count:", policy_base_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Step 21.6 – Handle missing grouping values

# COMMAND ----------

policy_base_df = (

    policy_base_df

    .withColumn(

        "customer_region",

        when(

            col("customer_region").isNull() |

            (trim(col("customer_region")) == ""),

            lit("UNKNOWN")

        ).otherwise(col("customer_region"))

    )

    .withColumn(

        "product_name",

        coalesce(
            col("product_name"),
            lit("UNKNOWN")
        )

    )

    .withColumn(

        "agent_name",

        coalesce(
            col("agent_name"),
            lit("UNKNOWN")
        )

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Implement region-wise aggregation
# MAGIC Step 21.7 – Calculate total policies

# COMMAND ----------

region_count_df = (

    policy_base_df

    .groupBy("customer_region")

    .agg(

        count("*").alias("total_policies")

    )

)

display(region_count_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 21.8 – Calculate total and average annual premium

# COMMAND ----------

region_premium_df = (

    policy_base_df

    .groupBy(
        "customer_region",
        "currency"
    )

    .agg(

        count("*")
        .alias("total_policies"),

        spark_sum("annual_premium")
        .alias("total_annual_premium"),

        round(
            avg("annual_premium"),
            2
        ).alias("avg_annual_premium"),

        spark_max("annual_premium")
        .alias("highest_annual_premium"),

        spark_min("annual_premium")
        .alias("lowest_annual_premium")

    )

)

display(region_premium_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Conditional aggregation
# MAGIC Step 21.9 – Calculate active and lapsed policies

# COMMAND ----------

region_status_df = (

    policy_base_df

    .groupBy("customer_region")

    .agg(

        count("*")
        .alias("total_policies"),

        spark_sum(

            when(

                col("business_policy_status") == "ACTIVE",

                1

            ).otherwise(0)

        ).alias("active_policies"),

        spark_sum(

            when(

                col("business_policy_status") == "LAPSED",

                1

            ).otherwise(0)

        ).alias("lapsed_policies")

    )

)

display(region_status_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Alternative approach
# MAGIC
# MAGIC # count(
# MAGIC
# MAGIC #     when(
# MAGIC #         col("business_policy_status") == "ACTIVE",
# MAGIC #         1
# MAGIC #     )
# MAGIC
# MAGIC # ).alias("active_policies")

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Calculate business KPI percentages
# MAGIC Step 21.10 – Active and lapse percentages
# MAGIC

# COMMAND ----------

region_status_df = (

    region_status_df

    .withColumn(

        "active_policy_percentage",

        round(

            col("active_policies") /
            col("total_policies") * 100,

            2

        )

    )

    .withColumn(

        "lapse_percentage",

        round(

            col("lapsed_policies") /
            col("total_policies") * 100,

            2

        )

    )

)

display(region_status_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 21.11 – Create reusable KPI function

# COMMAND ----------

def calculate_policy_kpis(df, group_columns):

    required = group_columns + [
        "policy_id",
        "annual_premium",
        "business_policy_status",
        "remaining_maturity_days"
    ]

    missing = [
        c for c in required
        if c not in df.columns
    ]

    if missing:

        raise ValueError(
            f"Missing columns: {missing}"
        )

    result_df = (

        df

        .groupBy(*group_columns)

        .agg(

            count("*")
            .alias("total_policies"),

            spark_sum(

                when(
                    col("business_policy_status") == "ACTIVE",
                    1
                ).otherwise(0)

            ).alias("active_policies"),

            spark_sum(

                when(
                    col("business_policy_status") == "LAPSED",
                    1
                ).otherwise(0)

            ).alias("lapsed_policies"),

            spark_sum(

                when(
                    col("business_policy_status") == "MATURED",
                    1
                ).otherwise(0)

            ).alias("matured_policies"),

            spark_sum(

                when(

                    (col("business_policy_status") == "ACTIVE") &

                    col("remaining_maturity_days").between(0, 30),

                    1

                ).otherwise(0)

            ).alias("upcoming_maturity_policies"),

            spark_sum("annual_premium")
            .alias("total_annual_premium"),

            round(
                avg("annual_premium"),
                2
            ).alias("avg_annual_premium"),

            spark_max("annual_premium")
            .alias("highest_annual_premium"),

            spark_min("annual_premium")
            .alias("lowest_annual_premium")

        )

        .withColumn(

            "active_policy_percentage",

            round(

                col("active_policies") /
                col("total_policies") * 100,

                2

            )

        )

        .withColumn(

            "lapse_percentage",

            round(

                col("lapsed_policies") /
                col("total_policies") * 100,

                2

            )

        )

    )

    return result_df

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Generate multiple business reports
# MAGIC Step 21.12 – Region-wise KPIs

# COMMAND ----------

region_kpi_df = calculate_policy_kpis(

    policy_base_df,

    [
        "customer_region",
        "currency"
    ]

)

display(region_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 21.13 – Product-wise KPIs

# COMMAND ----------

product_kpi_df = calculate_policy_kpis(

    policy_base_df,

    [
        "product_id",
        "product_name",
        "currency"
    ]

)

display(product_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 21.14 – Agent-wise KPIs

# COMMAND ----------

agent_kpi_df = calculate_policy_kpis(

    policy_base_df,

    [
        "agent_id",
        "agent_name",
        "currency"
    ]

)

display(agent_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 21.15 – Status-wise KPIs

# COMMAND ----------

status_kpi_df = calculate_policy_kpis(

    policy_base_df,

    [
        "business_policy_status",
        "currency"
    ]

)

display(status_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Configuration-driven Gold processing
# MAGIC Step 21.16 – Create report configuration

# COMMAND ----------

report_config = [

    {
        "report_name": "region_policy_kpis",
        "group_columns": [
            "customer_region",
            "currency"
        ]
    },

    {
        "report_name": "product_policy_kpis",
        "group_columns": [
            "product_id",
            "product_name",
            "currency"
        ]
    },

    {
        "report_name": "agent_policy_kpis",
        "group_columns": [
            "agent_id",
            "agent_name",
            "currency"
        ]
    },

    {
        "report_name": "status_policy_kpis",
        "group_columns": [
            "business_policy_status",
            "currency"
        ]
    }

]

# COMMAND ----------

# MAGIC %md
# MAGIC Step 21.17 – Create reusable reconciliation function

# COMMAND ----------

def validate_kpi_report(source_df, report_df):

    source_count = source_df.count()

    represented_count = (

        report_df

        .agg(
            spark_sum("total_policies")
        )

        .first()[0]

    ) or 0

    if source_count != represented_count:

        raise RuntimeError(
            "Policy count reconciliation failed"
        )

    source_financial = (

        source_df

        .groupBy("currency")

        .agg(

            spark_sum("annual_premium")
            .alias("premium")

        )

    )

    target_financial = (

        report_df

        .groupBy("currency")

        .agg(

            spark_sum("total_annual_premium")
            .alias("premium")

        )

    )

    differences = (

        source_financial.exceptAll(target_financial)

        .unionByName(

            target_financial.exceptAll(
                source_financial
            )

        )

    )

    if differences.limit(1).count() > 0:

        raise RuntimeError(
            "Financial reconciliation failed"
        )

    print("Policy Count Reconciliation SUCCESS")

    print("Financial Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 21.18 – Execute validation

# COMMAND ----------

validate_kpi_report(

    policy_base_df,

    region_kpi_df

)

# COMMAND ----------

# MAGIC %md
# MAGIC 15. Create Gold audit table
# MAGIC Step 21.19 – Create audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.aggregation_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC     report_name STRING,
# MAGIC     source_count BIGINT,
# MAGIC     target_count BIGINT,
# MAGIC     represented_policy_count BIGINT,
# MAGIC     processing_status STRING,
# MAGIC     error_message STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC 16. Execute dynamic Gold pipeline
# MAGIC Step 21.20 – Generate and store all reports

# COMMAND ----------

from datetime import datetime, timezone

run_id = str(uuid.uuid4())

audit_results = []

failed_reports = []

source_count = policy_base_df.count()

reporting_dates = (

    policy_base_df

    .select("_reporting_date")

    .distinct()

    .collect()

)

if (
    len(reporting_dates) != 1 or
    reporting_dates[0][0] is None
):

    raise RuntimeError(
        "Expected one valid reporting date"
    )

reporting_date = reporting_dates[0][0]

# COMMAND ----------

for config in report_config:

    report_name = config["report_name"]

    target_table = (
        f"insurance_dev.gold.{report_name}"
    )

    target_count = None

    represented_count = None

    try:

        print(f"Processing: {report_name}")

        report_df = calculate_policy_kpis(

            policy_base_df,

            config["group_columns"]

        )

        validate_kpi_report(

            policy_base_df,

            report_df

        )

        report_df = (

            report_df

            .withColumn(
                "_aggregation_run_id",
                lit(run_id)
            )

            .withColumn(
                "_reporting_date",
                lit(reporting_date)
            )

            .withColumn(
                "_aggregation_timestamp",
                current_timestamp()
            )

        )

        expected_count = report_df.count()

        (

            report_df.write

            .format("delta")

            .mode("overwrite")

            .saveAsTable(target_table)

        )

        stored_df = spark.table(target_table)

        target_count = stored_df.count()

        if target_count != expected_count:

            raise RuntimeError(
                "Stored report count mismatch"
            )

        validate_kpi_report(
            policy_base_df,
            stored_df
        )

        represented_count = (

            stored_df

            .agg(
                spark_sum("total_policies")
            )

            .first()[0]

        ) or 0

        processing_status = "SUCCESS"

        error_message = None

        print(f"Completed: {report_name}")

    except Exception as e:

        processing_status = "FAILED"

        error_message = str(e)

        failed_reports.append(report_name)

        print(f"Failed: {report_name}")

    audit_results.append(

        (
            run_id,
            report_name,
            source_count,
            target_count,
            represented_count,
            processing_status,
            error_message,
            datetime.now(timezone.utc)
        )

    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 21.21 – Store audit results

# COMMAND ----------

audit_schema = spark.table(

    "insurance_dev.operations.aggregation_audit"

).schema

# COMMAND ----------

audit_df = spark.createDataFrame(

    audit_results,

    schema=audit_schema

)

display(audit_df)

# COMMAND ----------

(

    audit_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(

        "insurance_dev.operations.aggregation_audit"

    )

)

# COMMAND ----------

if failed_reports:

    raise RuntimeError(

        f"Failed reports: {failed_reports}"

    )

else:

    print("All Gold KPI Reports Completed Successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC 17. Step 21 – Final output verification
# MAGIC Output 1 – Verify Gold tables

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN insurance_dev.gold;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 2 – Verify region-wise report

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     customer_region,
# MAGIC     currency,
# MAGIC     total_policies,
# MAGIC     active_policies,
# MAGIC     lapsed_policies,
# MAGIC     total_annual_premium,
# MAGIC     avg_annual_premium,
# MAGIC     active_policy_percentage,
# MAGIC     lapse_percentage
# MAGIC
# MAGIC FROM insurance_dev.gold.region_policy_kpis
# MAGIC
# MAGIC ORDER BY total_annual_premium DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 3 – Verify audit history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.aggregation_audit
# MAGIC
# MAGIC ORDER BY execution_timestamp DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Output 4 – Business dashboard example

# COMMAND ----------

# MAGIC %md
# MAGIC Verify execution plan

# COMMAND ----------

region_kpi_df.explain("formatted")