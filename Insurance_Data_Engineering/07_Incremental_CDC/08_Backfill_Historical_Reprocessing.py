# Databricks notebook source
# MAGIC %md
# MAGIC Step 29.1 – Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from datetime import date, datetime, timezone

import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.2 – Define configurations

# COMMAND ----------

bronze_table = (
    "insurance_dev.bronze.payment_backfill_raw"
)

silver_table = (
    "insurance_dev.silver.payment_backfill_test"
)

gold_table = (
    "insurance_dev.gold.payment_backfill_kpis"
)

control_table = (
    "insurance_dev.operations.backfill_date_control"
)

audit_table = (
    "insurance_dev.operations.backfill_execution_audit"
)

run_id = str(uuid.uuid4())

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Implement parameterized notebook
# MAGIC Step 29.3 – Create Databricks widgets

# COMMAND ----------

dbutils.widgets.text(
    "start_date",
    "2026-12-03"
)

dbutils.widgets.text(
    "end_date",
    "2026-12-04"
)

dbutils.widgets.dropdown(
    "run_mode",
    "BACKFILL",
    ["BACKFILL", "REPROCESS"]
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.4 – Retrieve widget values

# COMMAND ----------

start_date = dbutils.widgets.get(
    "start_date"
)

end_date = dbutils.widgets.get(
    "end_date"
)

run_mode = dbutils.widgets.get(
    "run_mode"
)

print("Start Date:", start_date)
print("End Date:", end_date)
print("Run Mode:", run_mode)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.5 – Validate parameters

# COMMAND ----------

start_dt = date.fromisoformat(start_date)

end_dt = date.fromisoformat(end_date)

if start_dt > end_dt:

    raise ValueError(
        "Start date cannot be greater than end date"
    )

if run_mode not in ["BACKFILL", "REPROCESS"]:

    raise ValueError("Invalid run mode")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.6 – Generate 36,000 simulated payment records
# MAGIC Instead of manually creating thousands of records, we will use spark.range().

# COMMAND ----------

daily_config = [

    ("2026-12-01", 5000),
    ("2026-12-02", 6000),
    ("2026-12-03", 4500),
    ("2026-12-04", 7000),
    ("2026-12-05", 5500),
    ("2026-12-06", 8000)

]

daily_df = spark.createDataFrame(

    daily_config,

    ["payment_date", "record_count"]

)

display(daily_df)

# COMMAND ----------

source_df = (

    daily_df

    .withColumn(
        "record_number",
        F.explode(
            F.sequence(
                F.lit(1),
                F.col("record_count")
            )
        )
    )

    .withColumn(
        "payment_id",
        F.concat(
            F.lit("PAY_"),
            F.col("payment_date"),
            F.lit("_"),
            F.col("record_number")
        )
    )

    .withColumn(
        "payment_date",
        F.to_date("payment_date")
    )

    .withColumn(
        "amount",
        F.lit(100).cast("decimal(18,2)")
    )

    .withColumn(
        "currency",
        F.lit("SGD")
    )

    .withColumn(
        "source_version",
        F.lit(1).cast("long")
    )

    .withColumn(
        "_ingestion_timestamp",
        F.current_timestamp()
    )

    .select(
        "payment_id",
        "payment_date",
        "amount",
        "currency",
        "source_version",
        "_ingestion_timestamp"
    )

)

display(source_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.7 – Validate source count

# COMMAND ----------

source_count = source_df.count()

print("Total Source Records:", source_count)

if source_count != 36000:

    raise RuntimeError(
        "Source record count mismatch"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.8 – Store historical Bronze data

# COMMAND ----------

if not spark.catalog.tableExists(bronze_table):

    (
        source_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(bronze_table)
    )

    print("Bronze table created")

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Simulate previous successful pipeline executions
# MAGIC Step 29.9 – Initialize Silver table

# COMMAND ----------

successful_dates = [

    "2026-12-01",
    "2026-12-02",
    "2026-12-05",
    "2026-12-06"

]

initial_silver_df = (

    spark.table(bronze_table)

    .filter(
        F.col("payment_date").isin(
            successful_dates
        )
    )

    .withColumn(
        "_processing_run_id",
        F.lit("INITIAL_LOAD")
    )

    .withColumn(
        "_processing_timestamp",
        F.current_timestamp()
    )

)

if not spark.catalog.tableExists(silver_table):

    (
        initial_silver_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(silver_table)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.10 – Verify Silver data
# MAGIC
# MAGIC

# COMMAND ----------

display(

    spark.table(silver_table)

    .groupBy("payment_date")

    .count()

    .orderBy("payment_date")

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.11 – Create initial Gold report

# COMMAND ----------

def generate_payment_kpis(df):

    return (

        df

        .groupBy(
            "payment_date",
            "currency"
        )

        .agg(

            F.count("*")
            .alias("total_payments"),

            F.sum("amount")
            .alias("total_premium"),

            F.avg("amount")
            .alias("average_premium")

        )

        .withColumn(
            "_report_updated_at",
            F.current_timestamp()
        )

    )

# COMMAND ----------

initial_gold_df = generate_payment_kpis(

    spark.table(silver_table)

)

if not spark.catalog.tableExists(gold_table):

    (
        initial_gold_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(gold_table)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Implement date-level control table
# MAGIC Step 29.12 – Create control table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.backfill_date_control
# MAGIC (
# MAGIC     dataset_name STRING,
# MAGIC     processing_date DATE,
# MAGIC     expected_count BIGINT,
# MAGIC     processed_count BIGINT,
# MAGIC     processing_status STRING,
# MAGIC     last_run_id STRING,
# MAGIC     last_updated_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.13 – Initialize historical execution status

# COMMAND ----------

control_data = [

    ("premium_payment", "2026-12-01",
     5000, 5000, "SUCCESS"),

    ("premium_payment", "2026-12-02",
     6000, 6000, "SUCCESS"),

    ("premium_payment", "2026-12-03",
     4500, 0, "FAILED"),

    ("premium_payment", "2026-12-04",
     7000, 0, "FAILED"),

    ("premium_payment", "2026-12-05",
     5500, 5500, "SUCCESS"),

    ("premium_payment", "2026-12-06",
     8000, 8000, "SUCCESS")

]

control_df = spark.createDataFrame(

    control_data,

    """
    dataset_name STRING,
    processing_date STRING,
    expected_count LONG,
    processed_count LONG,
    processing_status STRING
    """

)

control_df = (

    control_df

    .withColumn(
        "processing_date",
        F.to_date("processing_date")
    )

    .withColumn(
        "last_run_id",
        F.lit("INITIAL_LOAD")
    )

    .withColumn(
        "last_updated_at",
        F.current_timestamp()
    )

)

control_df.createOrReplaceTempView(
    "backfill_control_initial"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.operations.backfill_date_control t
# MAGIC
# MAGIC USING backfill_control_initial s
# MAGIC
# MAGIC ON t.dataset_name = s.dataset_name
# MAGIC
# MAGIC AND t.processing_date = s.processing_date
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Identify failed historical dates
# MAGIC Step 29.14 – Read control table

# COMMAND ----------

requested_dates_df = (

    spark.table(control_table)

    .filter(
        F.col("dataset_name") ==
        "premium_payment"
    )

    .filter(
        F.col("processing_date").between(
            start_dt,
            end_dt
        )
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.15 – Apply execution mode

# COMMAND ----------

if run_mode == "BACKFILL":

    selected_dates_df = (

        requested_dates_df

        .filter(
            F.col("processing_status").isin(
                "FAILED",
                "PENDING"
            )
        )

    )

else:

    selected_dates_df = requested_dates_df

# COMMAND ----------

selected_dates = [

    row["processing_date"]

    for row in selected_dates_df

    .select("processing_date")

    .distinct()

    .collect()

]

if not selected_dates:

    dbutils.notebook.exit(
        "No dates require backfill"
    )

print("Selected Dates:", selected_dates)

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Read only required historical records
# MAGIC Step 29.16 – Filter Bronze data

# COMMAND ----------

backfill_df = (

    spark.table(bronze_table)

    .filter(
        F.col("payment_date").isin(
            selected_dates
        )
    )

)

display(backfill_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.17 – Verify historical source counts

# COMMAND ----------

actual_counts_df = (

    backfill_df

    .groupBy("payment_date")

    .count()

    .withColumnRenamed(
        "payment_date",
        "processing_date"
    )

    .withColumnRenamed(
        "count",
        "actual_count"
    )

)

# COMMAND ----------

expected_counts_df = (

    selected_dates_df

    .select(
        "processing_date",
        "expected_count"
    )

)

count_validation_df = (

    expected_counts_df

    .join(
        actual_counts_df,
        "processing_date",
        "left"
    )

    .fillna(
        0,
        subset=["actual_count"]
    )

)

display(count_validation_df)

# COMMAND ----------

if count_validation_df.filter(

    F.col("expected_count") !=
    F.col("actual_count")

).limit(1).count() > 0:

    raise RuntimeError(
        "Historical source data is incomplete"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Data quality and deduplication
# MAGIC Step 29.18 – Validate historical records

# COMMAND ----------

invalid_df = backfill_df.filter(

    F.col("payment_id").isNull() |

    (F.trim("payment_id") == "") |

    F.col("payment_date").isNull() |

    F.col("amount").isNull() |

    (F.col("amount") < 0) |

    F.col("currency").isNull() |

    F.col("source_version").isNull()

)

if invalid_df.limit(1).count() > 0:

    display(invalid_df)

    raise RuntimeError(
        "Historical data quality validation failed"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.19 – Validate duplicate payment versions

# COMMAND ----------

duplicate_df = (

    backfill_df

    .groupBy(
        "payment_id",
        "source_version"
    )

    .count()

    .filter(F.col("count") > 1)

)

if duplicate_df.limit(1).count() > 0:

    raise RuntimeError(
        "Ambiguous duplicate payment versions"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.20 – Retrieve latest payment records

# COMMAND ----------

window_spec = (

    Window

    .partitionBy("payment_id")

    .orderBy(
        F.col("source_version").desc()
    )

)

processed_df = (

    backfill_df

    .withColumn(
        "_rn",
        F.row_number().over(window_spec)
    )

    .filter(F.col("_rn") == 1)

    .drop("_rn")

    .withColumn(
        "_processing_run_id",
        F.lit(run_id)
    )

    .withColumn(
        "_processing_timestamp",
        F.current_timestamp()
    )

)

display(processed_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 14. Create execution audit table
# MAGIC Step 29.21 – Create audit structure

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.backfill_execution_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC     run_mode STRING,
# MAGIC     start_date DATE,
# MAGIC     end_date DATE,
# MAGIC     selected_dates ARRAY<DATE>,
# MAGIC     source_count BIGINT,
# MAGIC     target_count BIGINT,
# MAGIC     processing_status STRING,
# MAGIC     error_message STRING,
# MAGIC     start_time TIMESTAMP,
# MAGIC     end_time TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.22 – Register execution start

# COMMAND ----------

execution_start = datetime.now(
    timezone.utc
)

backfill_count = processed_df.count()

audit_data = [

    (
        run_id,
        run_mode,
        start_dt,
        end_dt,
        selected_dates,
        backfill_count,
        None,
        "RUNNING",
        None,
        execution_start,
        None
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

# COMMAND ----------

# MAGIC %md
# MAGIC 15. Implement Silver and Gold Backfill
# MAGIC Step 29.23 – Create reusable Silver MERGE function

# COMMAND ----------

def merge_silver(df):

    df.createOrReplaceTempView(
        "payment_backfill_staging"
    )

    spark.sql(f"""

        MERGE INTO {silver_table} t

        USING payment_backfill_staging s

        ON t.payment_id = s.payment_id

        WHEN MATCHED

        AND s.source_version > t.source_version

        THEN UPDATE SET *

        WHEN NOT MATCHED

        THEN INSERT *

    """)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.24 – Create reusable Gold MERGE function

# COMMAND ----------

def merge_gold(selected_dates):

    affected_silver_df = (

        spark.table(silver_table)

        .filter(
            F.col("payment_date").isin(
                selected_dates
            )
        )

    )

    recalculated_df = generate_payment_kpis(
        affected_silver_df
    )

    recalculated_df.createOrReplaceTempView(
        "backfill_gold_staging"
    )

    spark.sql(f"""

        MERGE INTO {gold_table} t

        USING backfill_gold_staging s

        ON t.payment_date = s.payment_date

        AND t.currency = s.currency

        WHEN MATCHED THEN UPDATE SET *

        WHEN NOT MATCHED THEN INSERT *

    """)

    return recalculated_df

# COMMAND ----------

# MAGIC %md
# MAGIC 16. Data reconciliation functions
# MAGIC Step 29.25 – Validate Silver data

# COMMAND ----------

def validate_silver(source_df):

    comparison_columns = [

        "payment_id",
        "payment_date",
        "amount",
        "currency",
        "source_version"

    ]

    expected_df = source_df.select(
        *comparison_columns
    )

    actual_df = (

        spark.table(silver_table)

        .join(
            source_df.select("payment_id"),
            "payment_id",
            "left_semi"
        )

        .select(*comparison_columns)

    )

    if (

        expected_df.exceptAll(actual_df)
        .limit(1).count() > 0

        or

        actual_df.exceptAll(expected_df)
        .limit(1).count() > 0

    ):

        raise RuntimeError(
            "Silver reconciliation failed"
        )

    return actual_df.count()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.26 – Validate Gold data

# COMMAND ----------

def validate_gold(expected_df, selected_dates):

    columns = [

        "payment_date",
        "currency",
        "total_payments",
        "total_premium",
        "average_premium"

    ]

    expected = expected_df.select(*columns)

    actual = (

        spark.table(gold_table)

        .filter(
            F.col("payment_date").isin(
                selected_dates
            )
        )

        .select(*columns)

    )

    if (

        expected.exceptAll(actual)
        .limit(1).count() > 0

        or

        actual.exceptAll(expected)
        .limit(1).count() > 0

    ):

        raise RuntimeError(
            "Gold reconciliation failed"
        )

# COMMAND ----------

# MAGIC %md
# MAGIC 17. Implement control and audit update functions
# MAGIC Step 29.27 – Create control update function

# COMMAND ----------

def update_date_control(selected_dates):

    processed_counts_df = (

        spark.table(silver_table)

        .filter(
            F.col("payment_date").isin(
                selected_dates
            )
        )

        .groupBy("payment_date")

        .count()

        .withColumnRenamed(
            "payment_date",
            "processing_date"
        )

        .withColumnRenamed(
            "count",
            "processed_count"
        )

        .withColumn(
            "dataset_name",
            F.lit("premium_payment")
        )

        .withColumn(
            "run_id",
            F.lit(run_id)
        )

    )

    processed_counts_df.createOrReplaceTempView(
        "backfill_control_update"
    )

    spark.sql(f"""

        MERGE INTO {control_table} t

        USING backfill_control_update s

        ON t.dataset_name = s.dataset_name

        AND t.processing_date = s.processing_date

        WHEN MATCHED

        AND t.expected_count = s.processed_count

        THEN UPDATE SET

            t.processed_count = s.processed_count,

            t.processing_status = 'SUCCESS',

            t.last_run_id = s.run_id,

            t.last_updated_at = current_timestamp()

    """)

    verified_count = (

        spark.table(control_table)

        .filter(
            F.col("dataset_name") ==
            "premium_payment"
        )

        .filter(
            F.col("processing_date").isin(
                selected_dates
            )
        )

        .filter(
            F.col("processing_status") ==
            "SUCCESS"
        )

        .filter(
            F.col("last_run_id") == run_id
        )

        .count()

    )

    if verified_count != len(selected_dates):

        raise RuntimeError(
            "Date control update failed"
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.28 – Create reusable audit update function

# COMMAND ----------

from delta.tables import DeltaTable

def update_audit(
    status,
    target_count=None,
    error_message=None
):

    audit_delta = DeltaTable.forName(
        spark,
        audit_table
    )

    audit_delta.update(

        condition=(
            F.col("run_id") == run_id
        ),

        set={

            "processing_status":
                F.lit(status),

            "target_count":
                F.lit(target_count).cast("long"),

            "error_message":
                F.lit(error_message).cast("string"),

            "end_time":
                F.current_timestamp()

        }

    )

# COMMAND ----------

# MAGIC %md
# MAGIC 18. Execute complete Backfill pipeline
# MAGIC Step 29.29 – Implement error handling

# COMMAND ----------

target_count = None

try:

    # Step 1: Silver processing

    merge_silver(processed_df)

    print("Silver MERGE SUCCESS")


    # Step 2: Silver validation

    target_count = validate_silver(
        processed_df
    )

    print("Silver Validation SUCCESS")


    # Step 3: Gold processing

    expected_gold_df = merge_gold(
        selected_dates
    )

    print("Gold MERGE SUCCESS")


    # Step 4: Gold validation

    validate_gold(
        expected_gold_df,
        selected_dates
    )

    print("Gold Validation SUCCESS")


    # Step 5: Update date control

    update_date_control(
        selected_dates
    )

    print("Control Update SUCCESS")


    # Step 6: Update audit

    update_audit(
        status="SUCCESS",
        target_count=target_count
    )

    print("Backfill Pipeline SUCCESS")


except Exception as e:

    update_audit(

        status="FAILED",

        target_count=target_count,

        error_message=str(e)[:4000]

    )

    print("Backfill Pipeline FAILED")

    raise

# COMMAND ----------

# MAGIC %md
# MAGIC 19. Verify final output
# MAGIC Step 29.30 – Verify Silver record count

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     payment_date,
# MAGIC
# MAGIC     COUNT(*) AS total_records
# MAGIC
# MAGIC FROM insurance_dev.silver.payment_backfill_test
# MAGIC
# MAGIC GROUP BY payment_date
# MAGIC
# MAGIC ORDER BY payment_date;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.31 – Verify Gold reports

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.gold.payment_backfill_kpis
# MAGIC
# MAGIC ORDER BY payment_date;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.32 – Verify duplicate records

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     payment_id,
# MAGIC
# MAGIC     COUNT(*) AS duplicate_count
# MAGIC
# MAGIC FROM insurance_dev.silver.payment_backfill_test
# MAGIC
# MAGIC GROUP BY payment_id
# MAGIC
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.33 – Verify control table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     processing_date,
# MAGIC
# MAGIC     expected_count,
# MAGIC
# MAGIC     processed_count,
# MAGIC
# MAGIC     processing_status
# MAGIC
# MAGIC FROM insurance_dev.operations.backfill_date_control
# MAGIC
# MAGIC ORDER BY processing_date;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 29.34 – Verify audit history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.backfill_execution_audit
# MAGIC
# MAGIC ORDER BY start_time DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC 20. Test pipeline idempotency
# MAGIC Step 29.35 – Rerun the notebook

# COMMAND ----------

# MAGIC %md
# MAGIC