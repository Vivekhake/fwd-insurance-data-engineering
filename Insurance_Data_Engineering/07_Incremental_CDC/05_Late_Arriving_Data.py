# Databricks notebook source
# MAGIC %md
# MAGIC Step 26.1 – Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timezone

import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.2 – Define configurations

# COMMAND ----------

bronze_table = (
    "insurance_dev.bronze.payment_late_arrival_raw"
)

silver_table = (
    "insurance_dev.silver.payment_late_arrival"
)

gold_table = (
    "insurance_dev.gold.daily_premium_collection_test"
)

audit_table = (
    "insurance_dev.operations.late_arrival_audit"
)

control_table = (
    "insurance_dev.operations.payment_batch_control"
)

run_id = str(uuid.uuid4())

late_arrival_threshold = 7

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Create initial payment dataset
# MAGIC Step 26.3 – Prepare initial source records

# COMMAND ----------

data = [
    ("PAY001", "2026-12-01", "2026-12-01", 5000, 1),
    ("PAY002", "2026-12-02", "2026-12-02", 7000, 1),
    ("PAY003", "2026-12-03", "2026-12-03", 9000, 1)
]

columns = [
    "payment_id",
    "payment_date",
    "ingestion_date",
    "amount",
    "batch_id"
]

initial_df = spark.createDataFrame(data, columns)

initial_df = (
    initial_df
    .withColumn("payment_date", F.to_date("payment_date"))
    .withColumn("ingestion_date", F.to_date("ingestion_date"))
    .withColumn("amount", F.col("amount").cast("decimal(18,2)"))
    .withColumn("currency", F.lit("SGD"))
    .withColumn(
        "_ingestion_timestamp",
        F.current_timestamp()
    )
)

display(initial_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.4 – Store initial Bronze data

# COMMAND ----------

if not spark.catalog.tableExists(bronze_table):

    (
        initial_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(bronze_table)
    )

    print("Initial Bronze table created")

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Identify late-arriving records
# MAGIC Step 26.5 – Create reusable late-arrival function

# COMMAND ----------

def classify_late_arrival(df, threshold=7):

    return (
        df
        .withColumn(
            "delay_days",
            F.datediff(
                F.col("ingestion_date"),
                F.col("payment_date")
            )
        )
        .withColumn(
            "is_late_arrival",
            F.col("delay_days") > 0
        )
        .withColumn(
            "arrival_category",

            F.when(
                F.col("delay_days").isNull(),
                "INVALID_DATE"
            )
            .when(
                F.col("delay_days") < 0,
                "INVALID_DATE"
            )
            .when(
                F.col("delay_days") == 0,
                "ON_TIME"
            )
            .when(
                F.col("delay_days") <= threshold,
                "LATE_ARRIVAL"
            )
            .otherwise("CRITICAL_DELAY")
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.6 – Initialize Silver table

# COMMAND ----------

initial_silver_df = classify_late_arrival(
    initial_df,
    late_arrival_threshold
)

if not spark.catalog.tableExists(silver_table):

    (
        initial_silver_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(silver_table)
    )

display(initial_silver_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Generate initial Gold report
# MAGIC Step 26.7 – Create reusable aggregation function

# COMMAND ----------

def generate_premium_report(df):

    return (
        df
        .groupBy("payment_date", "currency")
        .agg(

            F.count("*")
            .alias("total_payments"),

            F.sum("amount")
            .alias("total_premium"),

            F.avg("amount")
            .alias("average_premium"),

            F.sum(
                F.when(
                    F.col("is_late_arrival") == True,
                    1
                ).otherwise(0)
            ).alias("late_payment_count")

        )
        .withColumn(
            "_report_updated_at",
            F.current_timestamp()
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.8 – Store initial Gold report

# COMMAND ----------

initial_gold_df = generate_premium_report(
    spark.table(silver_table)
)

if not spark.catalog.tableExists(gold_table):

    (
        initial_gold_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(gold_table)
    )

display(spark.table(gold_table))

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Create incremental batch control
# MAGIC Step 26.9 – Create control table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.payment_batch_control
# MAGIC (
# MAGIC     dataset_name STRING,
# MAGIC     last_processed_batch BIGINT,
# MAGIC     last_run_id STRING,
# MAGIC     last_success_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.10 – Initialize checkpoint

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.operations.payment_batch_control t
# MAGIC
# MAGIC USING
# MAGIC (
# MAGIC     SELECT
# MAGIC         'premium_payment' AS dataset_name,
# MAGIC         CAST(1 AS BIGINT) AS last_processed_batch,
# MAGIC         'INITIAL_LOAD' AS last_run_id,
# MAGIC         current_timestamp() AS last_success_timestamp
# MAGIC ) s
# MAGIC
# MAGIC ON t.dataset_name = s.dataset_name
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Simulate late-arriving payment
# MAGIC Step 26.11 – Create incoming payment record

# COMMAND ----------

late_data = [
    ("PAY004", "2026-12-01", "2026-12-09", 3000, 2)
]

late_df = spark.createDataFrame(
    late_data,
    columns
)

late_df = (
    late_df
    .withColumn("payment_date", F.to_date("payment_date"))
    .withColumn("ingestion_date", F.to_date("ingestion_date"))
    .withColumn("amount", F.col("amount").cast("decimal(18,2)"))
    .withColumn("currency", F.lit("SGD"))
    .withColumn(
        "_ingestion_timestamp",
        F.current_timestamp()
    )
)

display(late_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.12 – Ingest late data into Bronze

# COMMAND ----------

late_df.createOrReplaceTempView(
    "late_payment_staging"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.bronze.payment_late_arrival_raw t
# MAGIC
# MAGIC USING late_payment_staging s
# MAGIC
# MAGIC ON t.payment_id = s.payment_id
# MAGIC AND t.batch_id = s.batch_id
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Read incremental data
# MAGIC Step 26.13 – Retrieve last processed batch

# COMMAND ----------

control_rows = (
    spark.table(control_table)
    .filter(
        F.col("dataset_name") == "premium_payment"
    )
    .select("last_processed_batch")
    .collect()
)

if len(control_rows) != 1:
    raise RuntimeError("Invalid payment control records")

last_batch = control_rows[0][0]

print("Last Processed Batch:", last_batch)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.14 – Identify latest batch

# COMMAND ----------

upper_batch = (
    spark.table(bronze_table)
    .agg(F.max("batch_id"))
    .first()[0]
)

if upper_batch is None or upper_batch <= last_batch:

    dbutils.notebook.exit(
        "No pending payment batches"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.15 – Read pending records

# COMMAND ----------

incremental_df = (
    spark.table(bronze_table)
    .filter(
        (F.col("batch_id") > last_batch) &
        (F.col("batch_id") <= upper_batch)
    )
)

display(incremental_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Incorrect approach:

# COMMAND ----------

# df.filter(
#     F.col("payment_date") == F.current_date()
# )

# COMMAND ----------

# MAGIC %md
# MAGIC Correct approach:

# COMMAND ----------

# df.filter(
#     F.col("batch_id") > last_batch
# )

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Data quality and deduplication
# MAGIC Step 26.16 – Validate incoming records

# COMMAND ----------

invalid_df = incremental_df.filter(

    F.col("payment_id").isNull() |

    (F.trim("payment_id") == "") |

    F.col("payment_date").isNull() |

    F.col("ingestion_date").isNull() |

    F.col("amount").isNull() |

    (F.col("amount") < 0) |

    F.col("currency").isNull() |

    (
        F.col("payment_date") >
        F.col("ingestion_date")
    )

)

if invalid_df.limit(1).count() > 0:

    display(invalid_df)

    raise RuntimeError(
        "Payment data quality validation failed"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.17 – Validate source uniqueness

# COMMAND ----------

duplicate_df = (
    incremental_df
    .groupBy("payment_id", "batch_id")
    .count()
    .filter(F.col("count") > 1)
)

if duplicate_df.limit(1).count() > 0:

    raise RuntimeError(
        "Duplicate payment records in same batch"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.18 – Retrieve latest payment version

# COMMAND ----------

window_spec = (
    Window
    .partitionBy("payment_id")
    .orderBy(F.col("batch_id").desc())
)

latest_df = (
    incremental_df
    .withColumn(
        "rn",
        F.row_number().over(window_spec)
    )
    .filter(F.col("rn") == 1)
    .drop("rn")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.19 – Classify late-arriving payments

# COMMAND ----------

processed_df = classify_late_arrival(
    latest_df,
    late_arrival_threshold
)

display(processed_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.20 – Identify old and new affected dates

# COMMAND ----------

existing_silver_df = spark.table(silver_table)

old_dates_df = (
    existing_silver_df
    .join(
        processed_df.select("payment_id"),
        on="payment_id",
        how="left_semi"
    )
    .select("payment_date", "currency")
)

new_dates_df = processed_df.select(
    "payment_date",
    "currency"
)

affected_dates_df = (
    old_dates_df
    .unionByName(new_dates_df)
    .distinct()
)

display(affected_dates_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.21 – Persist affected dates before MERGE

# COMMAND ----------

impact_table = (
    "insurance_dev.operations.payment_affected_dates"
)

impact_df = (
    affected_dates_df
    .withColumn(
        "starting_batch",
        F.lit(last_batch + 1)
    )
    .withColumn(
        "ending_batch",
        F.lit(upper_batch)
    )
)

if not spark.catalog.tableExists(impact_table):

    (
        impact_df.limit(0)
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(impact_table)
    )

impact_df.createOrReplaceTempView(
    "payment_impact_staging"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.operations.payment_affected_dates t
# MAGIC
# MAGIC USING payment_impact_staging s
# MAGIC
# MAGIC ON t.payment_date = s.payment_date
# MAGIC AND t.currency = s.currency
# MAGIC AND t.starting_batch = s.starting_batch
# MAGIC AND t.ending_batch = s.ending_batch
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC 15. Implement Silver Delta MERGE
# MAGIC Step 26.22 – Prepare Silver staging

# COMMAND ----------

processed_df.createOrReplaceTempView(
    "late_payment_silver_staging"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.23 – Execute MERGE

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.silver.payment_late_arrival t
# MAGIC
# MAGIC USING late_payment_silver_staging s
# MAGIC
# MAGIC ON t.payment_id = s.payment_id
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC AND s.batch_id > t.batch_id
# MAGIC
# MAGIC THEN UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC
# MAGIC THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.24 – Verify Silver output

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     payment_id,
# MAGIC     payment_date,
# MAGIC     ingestion_date,
# MAGIC     amount,
# MAGIC     delay_days,
# MAGIC     arrival_category
# MAGIC
# MAGIC FROM insurance_dev.silver.payment_late_arrival
# MAGIC
# MAGIC ORDER BY payment_id;

# COMMAND ----------

# MAGIC %md
# MAGIC 16. Reprocess only affected Gold reports
# MAGIC Step 26.25 – Read persisted affected dates

# COMMAND ----------

affected_dates_df = (
    spark.table(impact_table)
    .filter(
        (F.col("starting_batch") == last_batch + 1) &
        (F.col("ending_batch") == upper_batch)
    )
    .select("payment_date", "currency")
    .distinct()
)

display(affected_dates_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.26 – Retrieve affected Silver records

# COMMAND ----------

affected_payment_df = (
    spark.table(silver_table)
    .join(
        affected_dates_df,
        on=["payment_date", "currency"],
        how="left_semi"
    )
)

display(affected_payment_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.27 – Recalculate business KPIs

# COMMAND ----------

updated_gold_df = generate_premium_report(
    affected_payment_df
)

display(updated_gold_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.28 – Handle dates with no remaining payments

# COMMAND ----------

gold_staging_df = (
    affected_dates_df
    .join(
        updated_gold_df,
        on=["payment_date", "currency"],
        how="left"
    )
    .withColumn(
        "_remove_report",
        F.col("total_payments").isNull()
    )
)

gold_staging_df.createOrReplaceTempView(
    "affected_gold_staging"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.29 – Execute Gold MERGE

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.gold.daily_premium_collection_test t
# MAGIC
# MAGIC USING affected_gold_staging s
# MAGIC
# MAGIC ON t.payment_date = s.payment_date
# MAGIC AND t.currency = s.currency
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC AND s._remove_report = true
# MAGIC
# MAGIC THEN DELETE
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC AND s._remove_report = false
# MAGIC
# MAGIC THEN UPDATE SET
# MAGIC
# MAGIC     t.total_payments = s.total_payments,
# MAGIC     t.total_premium = s.total_premium,
# MAGIC     t.average_premium = s.average_premium,
# MAGIC     t.late_payment_count = s.late_payment_count,
# MAGIC     t._report_updated_at = current_timestamp()
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC AND s._remove_report = false
# MAGIC
# MAGIC THEN INSERT
# MAGIC (
# MAGIC     payment_date,
# MAGIC     currency,
# MAGIC     total_payments,
# MAGIC     total_premium,
# MAGIC     average_premium,
# MAGIC     late_payment_count,
# MAGIC     _report_updated_at
# MAGIC )
# MAGIC
# MAGIC VALUES
# MAGIC (
# MAGIC     s.payment_date,
# MAGIC     s.currency,
# MAGIC     s.total_payments,
# MAGIC     s.total_premium,
# MAGIC     s.average_premium,
# MAGIC     s.late_payment_count,
# MAGIC     current_timestamp()
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC 17. Final Gold output

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.gold.daily_premium_collection_test
# MAGIC
# MAGIC ORDER BY payment_date;

# COMMAND ----------

# MAGIC %md
# MAGIC 18. Data reconciliation
# MAGIC Step 26.30 – Validate Silver uniqueness

# COMMAND ----------

duplicate_payments = (
    spark.table(silver_table)
    .groupBy("payment_id")
    .count()
    .filter(F.col("count") > 1)
)

if duplicate_payments.limit(1).count() > 0:

    raise RuntimeError(
        "Duplicate Silver payments detected"
    )

print("Silver Uniqueness SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.31 – Validate affected Gold reports

# COMMAND ----------

validation_columns = [
    "payment_date",
    "currency",
    "total_payments",
    "total_premium",
    "average_premium",
    "late_payment_count"
]

expected_df = updated_gold_df.select(
    *validation_columns
)

actual_df = (
    spark.table(gold_table)
    .join(
        affected_dates_df,
        on=["payment_date", "currency"],
        how="left_semi"
    )
    .select(*validation_columns)
)

if (
    expected_df.exceptAll(actual_df).limit(1).count() > 0
    or
    actual_df.exceptAll(expected_df).limit(1).count() > 0
):

    raise RuntimeError(
        "Gold report reconciliation failed"
    )

print("Gold Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 19. Audit management
# MAGIC Step 26.32 – Create audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.late_arrival_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC     starting_batch BIGINT,
# MAGIC     ending_batch BIGINT,
# MAGIC     source_count BIGINT,
# MAGIC     late_arrival_count BIGINT,
# MAGIC     critical_delay_count BIGINT,
# MAGIC     affected_date_count BIGINT,
# MAGIC     processing_status STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.33 – Calculate audit metrics

# COMMAND ----------

source_count = incremental_df.count()

late_count = processed_df.filter(
    F.col("is_late_arrival") == True
).count()

critical_count = processed_df.filter(
    F.col("arrival_category") == "CRITICAL_DELAY"
).count()

affected_count = affected_dates_df.select(
    "payment_date"
).distinct().count()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.34 – Store audit results

# COMMAND ----------

audit_data = [
    (
        run_id,
        last_batch + 1,
        upper_batch,
        source_count,
        late_count,
        critical_count,
        affected_count,
        "TARGET_VALIDATED",
        datetime.now(timezone.utc)
    )
]

audit_df = spark.createDataFrame(
    audit_data,
    schema=spark.table(audit_table).schema
)

(
    audit_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(audit_table)
)

display(audit_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 20. Commit incremental checkpoint
# MAGIC Step 26.35 – Update batch control

# COMMAND ----------

spark.sql(f"""

UPDATE {control_table}

SET
    last_processed_batch = {upper_batch},
    last_run_id = '{run_id}',
    last_success_timestamp = current_timestamp()

WHERE dataset_name = 'premium_payment'

AND last_processed_batch = {last_batch}

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.36 – Verify checkpoint

# COMMAND ----------

committed_batch = (
    spark.table(control_table)
    .filter(
        F.col("dataset_name") == "premium_payment"
    )
    .select("last_processed_batch")
    .first()[0]
)

if committed_batch != upper_batch:

    raise RuntimeError(
        "Batch checkpoint commit failed"
    )

print("Checkpoint Commit SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 26.37 – Update audit status

# COMMAND ----------

spark.sql(f"""

UPDATE {audit_table}

SET processing_status = 'SUCCESS'

WHERE run_id = '{run_id}'

""")

# COMMAND ----------

# MAGIC %md
# MAGIC 21. Lookback Window implementation

# COMMAND ----------

lookback_days = 15

lookback_df = (
    spark.table(bronze_table)
    .filter(
        F.col("ingestion_date") >=
        F.date_sub(
            F.current_date(),
            lookback_days
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC