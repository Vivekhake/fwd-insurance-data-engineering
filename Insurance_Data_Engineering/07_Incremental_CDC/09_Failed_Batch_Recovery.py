# Databricks notebook source
# MAGIC %md
# MAGIC Step 30.1 – Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime, timezone

import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 30.2 – Define configurations

# COMMAND ----------

bronze_table = (
    "insurance_dev.bronze.payment_recovery_raw"
)

silver_table = (
    "insurance_dev.silver.payment_recovery_test"
)

gold_table = (
    "insurance_dev.gold.payment_recovery_kpis"
)

control_table = (
    "insurance_dev.operations.recovery_batch_control"
)

audit_table = (
    "insurance_dev.operations.recovery_task_audit"
)

checkpoint_table = (
    "insurance_dev.operations.recovery_checkpoint"
)

batch_id = "PAYMENT_BATCH_001"

run_id = str(uuid.uuid4())

expected_count = 50000

batch_sequence = 1

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Create persistent batch control
# MAGIC Step 30.3 – Create batch control table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.recovery_batch_control
# MAGIC (
# MAGIC     batch_id STRING,
# MAGIC     batch_sequence BIGINT,
# MAGIC     expected_count BIGINT,
# MAGIC     bronze_status STRING,
# MAGIC     silver_status STRING,
# MAGIC     gold_status STRING,
# MAGIC     checkpoint_status STRING,
# MAGIC     batch_status STRING,
# MAGIC     last_run_id STRING,
# MAGIC     updated_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 30.4 – Initialize batch information

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.operations.recovery_batch_control t
# MAGIC
# MAGIC USING
# MAGIC (
# MAGIC     SELECT
# MAGIC
# MAGIC         'PAYMENT_BATCH_001' AS batch_id,
# MAGIC
# MAGIC         CAST(1 AS BIGINT) AS batch_sequence,
# MAGIC
# MAGIC         CAST(50000 AS BIGINT) AS expected_count
# MAGIC
# MAGIC ) s
# MAGIC
# MAGIC ON t.batch_id = s.batch_id
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT
# MAGIC (
# MAGIC     batch_id,
# MAGIC     batch_sequence,
# MAGIC     expected_count,
# MAGIC     bronze_status,
# MAGIC     silver_status,
# MAGIC     gold_status,
# MAGIC     checkpoint_status,
# MAGIC     batch_status,
# MAGIC     updated_at
# MAGIC )
# MAGIC
# MAGIC VALUES
# MAGIC (
# MAGIC     s.batch_id,
# MAGIC     s.batch_sequence,
# MAGIC     s.expected_count,
# MAGIC     'PENDING',
# MAGIC     'PENDING',
# MAGIC     'PENDING',
# MAGIC     'PENDING',
# MAGIC     'PENDING',
# MAGIC     current_timestamp()
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Create task-level audit table
# MAGIC Step 30.5 – Create audit structure

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.recovery_task_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC     batch_id STRING,
# MAGIC     task_name STRING,
# MAGIC     processing_status STRING,
# MAGIC     record_count BIGINT,
# MAGIC     error_message STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 30.6 – Create reusable audit function

# COMMAND ----------

def write_audit(
    task_name,
    status,
    record_count=None,
    error_message=None
):

    audit_data = [

        (
            run_id,
            batch_id,
            task_name,
            status,
            record_count,
            error_message,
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

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Create reusable batch status functions
# MAGIC Step 30.7 – Update batch status

# COMMAND ----------

from delta.tables import DeltaTable

def update_batch_status(column_name, status):

    allowed_columns = [

        "bronze_status",
        "silver_status",
        "gold_status",
        "checkpoint_status",
        "batch_status"

    ]

    if column_name not in allowed_columns:

        raise ValueError("Invalid status column")

    control_delta = DeltaTable.forName(
        spark,
        control_table
    )

    control_delta.update(

        condition=(
            F.col("batch_id") == batch_id
        ),

        set={

            column_name: F.lit(status),

            "last_run_id": F.lit(run_id),

            "updated_at": F.current_timestamp()

        }

    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 30.8 – Retrieve batch status

# COMMAND ----------

def get_batch_status():

    rows = (

        spark.table(control_table)

        .filter(
            F.col("batch_id") == batch_id
        )

        .collect()

    )

    if len(rows) != 1:

        raise RuntimeError(
            "Invalid batch control information"
        )

    return rows[0].asDict()

# COMMAND ----------

print(get_batch_status())

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Simulate Bronze processing
# MAGIC Step 30.9 – Generate 50,000 source records

# COMMAND ----------

source_df = (

    spark.range(1, 50001)

    .withColumn(

        "payment_id",

        F.concat(
            F.lit("PAY_"),
            F.col("id")
        )

    )

    .withColumn(
        "payment_date",
        F.to_date(F.lit("2026-12-11"))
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
        "_batch_id",
        F.lit(batch_id)
    )

    .withColumn(
        "_ingestion_timestamp",
        F.current_timestamp()
    )

    .drop("id")

)

display(source_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 30.10 – Create Bronze processing function

# COMMAND ----------

def process_bronze():

    status = get_batch_status()

    if status["bronze_status"] == "SUCCESS":

        print("Bronze already completed. Skipping.")

        return

    if not spark.catalog.tableExists(bronze_table):

        (
            source_df.limit(0)
            .write
            .format("delta")
            .mode("append")
            .saveAsTable(bronze_table)
        )

    source_df.createOrReplaceTempView(
        "recovery_bronze_staging"
    )

    spark.sql(f"""

        MERGE INTO {bronze_table} t

        USING recovery_bronze_staging s

        ON t.payment_id = s.payment_id

        AND t._batch_id = s._batch_id

        WHEN NOT MATCHED THEN INSERT *

    """)

    stored_count = (

        spark.table(bronze_table)

        .filter(
            F.col("_batch_id") == batch_id
        )

        .count()

    )

    if stored_count != expected_count:

        raise RuntimeError(
            "Bronze count validation failed"
        )

    update_batch_status(
        "bronze_status",
        "SUCCESS"
    )

    write_audit(
        "BRONZE",
        "SUCCESS",
        stored_count
    )

    print("Bronze Processing SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 30.11 – Execute Bronze processing

# COMMAND ----------

process_bronze()

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Implement Silver processing
# MAGIC Step 30.12 – Create Silver processing function

# COMMAND ----------

def process_silver():

    status = get_batch_status()

    if status["silver_status"] == "SUCCESS":

        print("Silver already completed. Skipping.")

        return

    if status["bronze_status"] != "SUCCESS":

        raise RuntimeError(
            "Bronze processing is incomplete"
        )

    bronze_df = (

        spark.table(bronze_table)

        .filter(
            F.col("_batch_id") == batch_id
        )

    )

    invalid_df = bronze_df.filter(

        F.col("payment_id").isNull() |

        (F.trim("payment_id") == "") |

        F.col("payment_date").isNull() |

        F.col("amount").isNull() |

        (F.col("amount") < 0) |

        F.col("currency").isNull()

    )

    if invalid_df.limit(1).count() > 0:

        raise RuntimeError(
            "Silver data quality validation failed"
        )

    duplicate_df = (

        bronze_df

        .groupBy("payment_id")

        .count()

        .filter(F.col("count") > 1)

    )

    if duplicate_df.limit(1).count() > 0:

        raise RuntimeError(
            "Duplicate payment IDs detected"
        )

    silver_df = (

        bronze_df

        .withColumn(
            "currency",
            F.upper(F.trim("currency"))
        )

        .withColumn(
            "_processing_timestamp",
            F.current_timestamp()
        )

    )

    if not spark.catalog.tableExists(silver_table):

        (
            silver_df.limit(0)
            .write
            .format("delta")
            .mode("append")
            .saveAsTable(silver_table)
        )

    silver_df.createOrReplaceTempView(
        "recovery_silver_staging"
    )

    spark.sql(f"""

        MERGE INTO {silver_table} t

        USING recovery_silver_staging s

        ON t.payment_id = s.payment_id

        AND t._batch_id = s._batch_id

        WHEN NOT MATCHED THEN INSERT *

    """)

    stored_count = (

        spark.table(silver_table)

        .filter(
            F.col("_batch_id") == batch_id
        )

        .count()

    )

    if stored_count != expected_count:

        raise RuntimeError(
            "Silver count validation failed"
        )

    update_batch_status(
        "silver_status",
        "SUCCESS"
    )

    write_audit(
        "SILVER",
        "SUCCESS",
        stored_count
    )

    print("Silver Processing SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 30.13 – Execute Silver processing

# COMMAND ----------

process_silver()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 30.14 – Verify Silver records

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     _batch_id,
# MAGIC
# MAGIC     COUNT(*) AS total_records,
# MAGIC
# MAGIC     SUM(amount) AS total_amount
# MAGIC
# MAGIC FROM insurance_dev.silver.payment_recovery_test
# MAGIC
# MAGIC GROUP BY _batch_id;

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Implement Gold processing
# MAGIC Step 30.15 – Create Gold aggregation function

# COMMAND ----------

def generate_gold_kpis(df):

    return (

        df

        .groupBy(
            "_batch_id",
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

# MAGIC %md
# MAGIC Step 30.16 – Create Gold processing function

# COMMAND ----------

def process_gold(simulate_failure=False):

    status = get_batch_status()

    if status["gold_status"] == "SUCCESS":

        print("Gold already completed. Skipping.")

        return

    if status["silver_status"] != "SUCCESS":

        raise RuntimeError(
            "Silver processing is incomplete"
        )

    silver_df = (

        spark.table(silver_table)

        .filter(
            F.col("_batch_id") == batch_id
        )

    )

    if silver_df.count() != expected_count:

        raise RuntimeError(
            "Silver recovery validation failed"
        )

    if simulate_failure:

        raise RuntimeError(
            "Simulated Gold compute failure"
        )

    gold_df = generate_gold_kpis(
        silver_df
    )

    if not spark.catalog.tableExists(gold_table):

        (
            gold_df.limit(0)
            .write
            .format("delta")
            .mode("append")
            .saveAsTable(gold_table)
        )

    gold_df.createOrReplaceTempView(
        "recovery_gold_staging"
    )

    spark.sql(f"""

        MERGE INTO {gold_table} t

        USING recovery_gold_staging s

        ON t._batch_id = s._batch_id

        AND t.payment_date = s.payment_date

        AND t.currency = s.currency

        WHEN MATCHED THEN UPDATE SET *

        WHEN NOT MATCHED THEN INSERT *

    """)

    columns = [

        "_batch_id",
        "payment_date",
        "currency",
        "total_payments",
        "total_premium",
        "average_premium"

    ]

    expected_df = gold_df.select(*columns)

    actual_df = (

        spark.table(gold_table)

        .filter(
            F.col("_batch_id") == batch_id
        )

        .select(*columns)

    )

    if (

        expected_df.exceptAll(actual_df)
        .limit(1).count() > 0

        or

        actual_df.exceptAll(expected_df)
        .limit(1).count() > 0

    ):

        raise RuntimeError(
            "Gold reconciliation failed"
        )

    update_batch_status(
        "gold_status",
        "SUCCESS"
    )

    write_audit(
        "GOLD",
        "SUCCESS",
        actual_df.count()
    )

    print("Gold Processing SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Simulate actual pipeline failure
# MAGIC Step 30.17 – Execute Gold with failure simulation

# COMMAND ----------

try:

    process_gold(
        simulate_failure=True
    )

except Exception as e:

    update_batch_status(
        "gold_status",
        "FAILED"
    )

    update_batch_status(
        "batch_status",
        "FAILED"
    )

    write_audit(

        "GOLD",

        "FAILED",

        error_message=str(e)

    )

    raise

# COMMAND ----------

# MAGIC %md
# MAGIC Step 30.18 – Verify persistent batch status

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.recovery_batch_control;

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Implement checkpoint management
# MAGIC Step 30.19 – Create checkpoint table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.recovery_checkpoint
# MAGIC (
# MAGIC     dataset_name STRING,
# MAGIC     last_processed_batch BIGINT,
# MAGIC     last_batch_id STRING,
# MAGIC     last_run_id STRING,
# MAGIC     updated_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 30.20 – Initialize checkpoint

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.operations.recovery_checkpoint t
# MAGIC
# MAGIC USING
# MAGIC (
# MAGIC     SELECT 'premium_payment_recovery'
# MAGIC     AS dataset_name
# MAGIC ) s
# MAGIC
# MAGIC ON t.dataset_name = s.dataset_name
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT
# MAGIC (
# MAGIC     dataset_name,
# MAGIC     last_processed_batch,
# MAGIC     updated_at
# MAGIC )
# MAGIC
# MAGIC VALUES
# MAGIC (
# MAGIC     s.dataset_name,
# MAGIC     0,
# MAGIC     current_timestamp()
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC Step 30.21 – Create checkpoint commit function

# COMMAND ----------

def commit_checkpoint():

    status = get_batch_status()

    required_statuses = [

        "bronze_status",
        "silver_status",
        "gold_status"

    ]

    for column in required_statuses:

        if status[column] != "SUCCESS":

            raise RuntimeError(
                f"Cannot commit checkpoint: {column}"
            )

    checkpoint_delta = DeltaTable.forName(
        spark,
        checkpoint_table
    )

    checkpoint_delta.update(

        condition=(

            (
                F.col("dataset_name") ==
                "premium_payment_recovery"
            )

            &

            (
                F.col("last_processed_batch") ==
                batch_sequence - 1
            )

        ),

        set={

            "last_processed_batch":
                F.lit(batch_sequence),

            "last_batch_id":
                F.lit(batch_id),

            "last_run_id":
                F.lit(run_id),

            "updated_at":
                F.current_timestamp()

        }

    )

    checkpoint_rows = (

        spark.table(checkpoint_table)

        .filter(

            F.col("dataset_name") ==
            "premium_payment_recovery"

        )

        .collect()

    )

    if len(checkpoint_rows) != 1:

        raise RuntimeError(
            "Invalid checkpoint state"
        )

    checkpoint = checkpoint_rows[0]

    if (

        checkpoint["last_processed_batch"]
        != batch_sequence

        or

        checkpoint["last_batch_id"]
        != batch_id

    ):

        raise RuntimeError(
            "Checkpoint verification failed"
        )

    update_batch_status(
        "checkpoint_status",
        "SUCCESS"
    )

    write_audit(
        "CHECKPOINT",
        "SUCCESS"
    )

    update_batch_status(
        "batch_status",
        "SUCCESS"
    )

    print("Checkpoint Commit SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 14. Implement automatic recovery logic
# MAGIC Step 30.22 – Create reusable recovery function

# COMMAND ----------

def recover_pipeline():

    current_task = "BRONZE"

    try:

        update_batch_status(
            "batch_status",
            "RUNNING"
        )

        # Task 1: Bronze

        process_bronze()

        # Task 2: Silver

        current_task = "SILVER"

        process_silver()

        # Task 3: Gold

        current_task = "GOLD"

        process_gold(
            simulate_failure=False
        )

        # Task 4: Checkpoint

        current_task = "CHECKPOINT"

        commit_checkpoint()

        print("Pipeline Recovery SUCCESS")

    except Exception as e:

        status_columns = {

            "BRONZE": "bronze_status",

            "SILVER": "silver_status",

            "GOLD": "gold_status",

            "CHECKPOINT": "checkpoint_status"

        }

        update_batch_status(

            status_columns[current_task],

            "FAILED"

        )

        update_batch_status(
            "batch_status",
            "FAILED"
        )

        write_audit(

            current_task,

            "FAILED",

            error_message=str(e)[:4000]

        )

        raise

# COMMAND ----------

# MAGIC %md
# MAGIC Step 30.23 – Generate new recovery Run ID

# COMMAND ----------

run_id = str(uuid.uuid4())

print("Recovery Run ID:", run_id)

print("Original Batch ID:", batch_id)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 30.24 – Execute recovery pipeline

# COMMAND ----------

recover_pipeline()

# COMMAND ----------

# MAGIC %md
# MAGIC 15. Verify final output
# MAGIC Step 30.25 – Verify Silver count

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT COUNT(*) AS total_records
# MAGIC
# MAGIC FROM insurance_dev.silver.payment_recovery_test
# MAGIC
# MAGIC WHERE _batch_id = 'PAYMENT_BATCH_001';

# COMMAND ----------

# MAGIC %md
# MAGIC Step 30.26 – Verify duplicate records

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     payment_id,
# MAGIC
# MAGIC     _batch_id,
# MAGIC
# MAGIC     COUNT(*) AS duplicate_count
# MAGIC
# MAGIC FROM insurance_dev.silver.payment_recovery_test
# MAGIC
# MAGIC GROUP BY
# MAGIC     payment_id,
# MAGIC     _batch_id
# MAGIC
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 30.27 – Verify Gold report

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.gold.payment_recovery_kpis;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 30.28 – Verify checkpoint

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.recovery_checkpoint;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 30.29 – Verify audit history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     run_id,
# MAGIC
# MAGIC     batch_id,
# MAGIC
# MAGIC     task_name,
# MAGIC
# MAGIC     processing_status,
# MAGIC
# MAGIC     error_message,
# MAGIC
# MAGIC     execution_timestamp
# MAGIC
# MAGIC FROM insurance_dev.operations.recovery_task_audit
# MAGIC
# MAGIC ORDER BY execution_timestamp;