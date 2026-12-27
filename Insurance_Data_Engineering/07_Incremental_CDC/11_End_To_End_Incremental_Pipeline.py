# Databricks notebook source
# MAGIC %md
# MAGIC Step 32.1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from datetime import datetime, timezone

import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.2 – Define configurations

# COMMAND ----------

source_table = (
    "insurance_dev.landing.integration_payment_source"
)

bronze_table = (
    "insurance_dev.bronze.integration_payment_raw"
)

silver_table = (
    "insurance_dev.silver.integration_payment"
)

gold_table = (
    "insurance_dev.gold.integration_payment_kpis"
)

quarantine_table = (
    "insurance_dev.quarantine.integration_payment_rejected"
)

config_table = (
    "insurance_dev.operations.integration_source_config"
)

control_table = (
    "insurance_dev.operations.integration_watermark"
)

audit_table = (
    "insurance_dev.operations.integration_pipeline_audit"
)

dataset_name = "premium_payment"

run_id = str(uuid.uuid4())

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Implement metadata-driven configuration
# MAGIC Step 32.3 – Create source configuration table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.integration_source_config
# MAGIC (
# MAGIC     dataset_name STRING,
# MAGIC     source_system STRING,
# MAGIC     source_table STRING,
# MAGIC     bronze_table STRING,
# MAGIC     silver_table STRING,
# MAGIC     gold_table STRING,
# MAGIC     business_key STRING,
# MAGIC     watermark_column STRING,
# MAGIC     load_type STRING,
# MAGIC     transformation_type STRING,
# MAGIC     is_active BOOLEAN
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.4 – Register premium payment configuration

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.operations.integration_source_config t
# MAGIC
# MAGIC USING
# MAGIC (
# MAGIC     SELECT
# MAGIC
# MAGIC         'premium_payment' AS dataset_name,
# MAGIC
# MAGIC         'API_SIMULATION' AS source_system,
# MAGIC
# MAGIC         'insurance_dev.landing.integration_payment_source'
# MAGIC         AS source_table,
# MAGIC
# MAGIC         'insurance_dev.bronze.integration_payment_raw'
# MAGIC         AS bronze_table,
# MAGIC
# MAGIC         'insurance_dev.silver.integration_payment'
# MAGIC         AS silver_table,
# MAGIC
# MAGIC         'insurance_dev.gold.integration_payment_kpis'
# MAGIC         AS gold_table,
# MAGIC
# MAGIC         'payment_id' AS business_key,
# MAGIC
# MAGIC         'source_sequence' AS watermark_column,
# MAGIC
# MAGIC         'INCREMENTAL' AS load_type,
# MAGIC
# MAGIC         'MERGE' AS transformation_type,
# MAGIC
# MAGIC         true AS is_active
# MAGIC ) s
# MAGIC
# MAGIC ON t.dataset_name = s.dataset_name
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.5 – Read configuration dynamically

# COMMAND ----------

config_rows = (

    spark.table(config_table)

    .filter(
        (F.col("dataset_name") == dataset_name) &
        (F.col("is_active") == True)
    )

    .collect()

)

if len(config_rows) != 1:

    raise RuntimeError(
        "Invalid dataset configuration"
    )

config = config_rows[0].asDict()

source_table = config["source_table"]

bronze_table = config["bronze_table"]

silver_table = config["silver_table"]

gold_table = config["gold_table"]

business_key = config["business_key"]

watermark_column = config["watermark_column"]

print(config)

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Create simulated incremental source
# MAGIC Step 32.6 – Generate initial source data

# COMMAND ----------

source_data = [

    ("PAY001", "P101", "2026-12-09", 5000, 1),

    ("PAY002", "P102", "2026-12-09", 7000, 2),

    ("PAY003", "P103", "2026-12-10", 9000, 3),

    ("PAY004", "P104", "2026-12-10", 4000, 4),

    ("PAY005", "P105", "2026-12-11", 6000, 5)

]

source_schema = """

payment_id STRING,
policy_id STRING,
payment_date STRING,
amount LONG,
source_sequence LONG

"""

source_df = spark.createDataFrame(
    source_data,
    source_schema
)

source_df = (

    source_df

    .withColumn(
        "payment_date",
        F.to_date("payment_date")
    )

    .withColumn(
        "amount",
        F.col("amount").cast("decimal(18,2)")
    )

    .withColumn(
        "currency",
        F.lit("SGD")
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.7 – Store source data

# COMMAND ----------

if not spark.catalog.tableExists(source_table):

    (
        source_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(source_table)
    )

display(spark.table(source_table))

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Implement watermark management
# MAGIC Step 32.8 – Create watermark table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.integration_watermark
# MAGIC (
# MAGIC     dataset_name STRING,
# MAGIC     last_watermark BIGINT,
# MAGIC     pending_upper_watermark BIGINT,
# MAGIC     pending_source_version BIGINT,
# MAGIC     last_run_id STRING,
# MAGIC     processing_status STRING,
# MAGIC     updated_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.9 – Initialize watermark

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.operations.integration_watermark t
# MAGIC
# MAGIC USING
# MAGIC (
# MAGIC     SELECT 'premium_payment' AS dataset_name
# MAGIC ) s
# MAGIC
# MAGIC ON t.dataset_name = s.dataset_name
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT
# MAGIC (
# MAGIC     dataset_name,
# MAGIC     last_watermark,
# MAGIC     processing_status,
# MAGIC     updated_at
# MAGIC )
# MAGIC
# MAGIC VALUES
# MAGIC (
# MAGIC     s.dataset_name,
# MAGIC     0,
# MAGIC     'PENDING',
# MAGIC     current_timestamp()
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.10 – Create reusable watermark function

# COMMAND ----------

def get_control():

    rows = (

        spark.table(control_table)

        .filter(
            F.col("dataset_name") == dataset_name
        )

        .collect()

    )

    if len(rows) != 1:

        raise RuntimeError(
            "Invalid watermark configuration"
        )

    return rows[0].asDict()

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Create persistent audit framework
# MAGIC Step 32.11 – Create audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.integration_pipeline_audit
# MAGIC (
# MAGIC     run_id STRING,
# MAGIC     dataset_name STRING,
# MAGIC     lower_watermark BIGINT,
# MAGIC     upper_watermark BIGINT,
# MAGIC     source_count BIGINT,
# MAGIC     valid_count BIGINT,
# MAGIC     rejected_count BIGINT,
# MAGIC     processing_status STRING,
# MAGIC     error_message STRING,
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.12 – Create audit function

# COMMAND ----------

def write_audit(
    lower,
    upper,
    source_count,
    valid_count,
    rejected_count,
    status,
    error_message=None
):

    audit_data = [

        (
            run_id,
            dataset_name,
            lower,
            upper,
            source_count,
            valid_count,
            rejected_count,
            status,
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
# MAGIC 10. Implement incremental extraction
# MAGIC Step 32.13 – Capture fixed batch boundaries

# COMMAND ----------

def prepare_batch():

    control = get_control()

    lower = control["last_watermark"]

    if control["pending_upper_watermark"] is not None:

        return (
            lower,
            control["pending_upper_watermark"],
            control["pending_source_version"]
        )

    source_version = (

        spark.sql(
            f"DESCRIBE HISTORY {source_table}"
        )

        .agg(F.max("version"))

        .first()[0]

    )

    snapshot_df = (

        spark.read
        .format("delta")
        .option("versionAsOf", source_version)
        .table(source_table)

    )

    upper = (

        snapshot_df

        .agg(F.max(watermark_column))

        .first()[0]

    )

    if upper is None or upper <= lower:

        return lower, lower, source_version

    DeltaTable.forName(
        spark,
        control_table
    ).update(

        condition=(

            (F.col("dataset_name") == dataset_name) &

            (F.col("last_watermark") == lower) &

            F.col("pending_upper_watermark").isNull()

        ),

        set={

            "pending_upper_watermark": F.lit(upper),

            "pending_source_version":
                F.lit(source_version),

            "processing_status": F.lit("RUNNING"),

            "updated_at": F.current_timestamp()

        }

    )

    saved = get_control()

    if (

        saved["pending_upper_watermark"] != upper

        or

        saved["pending_source_version"] != source_version

    ):

        raise RuntimeError(
            "Batch boundary verification failed"
        )

    return lower, upper, source_version

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.14 – Read incremental data

# COMMAND ----------

def extract_incremental(
    lower,
    upper,
    source_version
):

    return (

        spark.read

        .format("delta")

        .option("versionAsOf", source_version)

        .table(source_table)

        .filter(

            (F.col(watermark_column) > lower) &

            (F.col(watermark_column) <= upper)

        )

    )

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Implement reusable Bronze ingestion
# MAGIC Step 32.15 – Create Delta MERGE utility

# COMMAND ----------

def merge_delta(
    df,
    target_table,
    merge_condition,
    matched_condition=None
):

    if not spark.catalog.tableExists(target_table):

        (
            df.limit(0)
            .write
            .format("delta")
            .mode("append")
            .saveAsTable(target_table)
        )

    df.createOrReplaceTempView(
        "integration_merge_staging"
    )

    update_clause = ""

    if matched_condition:

        update_clause = f"""

        WHEN MATCHED
        AND {matched_condition}
        THEN UPDATE SET *

        """

    spark.sql(f"""

        MERGE INTO {target_table} t

        USING integration_merge_staging s

        ON {merge_condition}

        {update_clause}

        WHEN NOT MATCHED THEN INSERT *

    """)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.16 – Implement Bronze processing

# COMMAND ----------

def process_bronze(df):

    bronze_df = (

        df

        .withColumn(
            "_source_system",
            F.lit(config["source_system"])
        )

        .withColumn(
            "_ingestion_run_id",
            F.lit(run_id)
        )

        .withColumn(
            "_ingestion_timestamp",
            F.current_timestamp()
        )

    )

    merge_delta(

        bronze_df,

        bronze_table,

        "t.source_sequence = s.source_sequence"

    )

    return bronze_df

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Implement Data Quality and Quarantine
# MAGIC Step 32.17 – Create validation function

# COMMAND ----------

def validate_data(df):

    rules = [

        F.when(

            F.col("payment_id").isNull() |

            (F.trim("payment_id") == ""),

            F.lit("INVALID_PAYMENT_ID")

        ),

        F.when(

            F.col("policy_id").isNull() |

            (F.trim("policy_id") == ""),

            F.lit("INVALID_POLICY_ID")

        ),

        F.when(

            F.col("amount").isNull() |

            (F.col("amount") < 0),

            F.lit("INVALID_AMOUNT")

        ),

        F.when(

            F.col("payment_date").isNull(),

            F.lit("INVALID_PAYMENT_DATE")

        ),

        F.when(

            F.col("currency").isNull() |

            (F.trim("currency") == ""),

            F.lit("INVALID_CURRENCY")

        )

    ]

    return (

        df

        .withColumn(

            "_dq_errors",

            F.filter(
                F.array(*rules),
                lambda x: x.isNotNull()
            )

        )

        .withColumn(

            "_dq_status",

            F.when(
                F.size("_dq_errors") == 0,
                "VALID"
            ).otherwise("INVALID")

        )

    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.18 – Store invalid records

# COMMAND ----------

def process_quarantine(df):

    rejected_df = (

        df

        .filter(F.col("_dq_status") == "INVALID")

        .withColumn(
            "_quarantine_status",
            F.lit("PENDING")
        )

        .withColumn(
            "_quarantine_timestamp",
            F.current_timestamp()
        )

    )

    merge_delta(

        rejected_df,

        quarantine_table,

        "t.source_sequence = s.source_sequence"

    )

    return rejected_df

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Implement Silver transformation
# MAGIC Step 32.19 – Cleaning and deduplication

# COMMAND ----------

def prepare_silver(df):

    window_spec = (

        Window

        .partitionBy(business_key)

        .orderBy(
            F.col(watermark_column).desc()
        )

    )

    return (

        df

        .filter(
            F.col("_dq_status") == "VALID"
        )

        .withColumn(
            "currency",
            F.upper(F.trim("currency"))
        )

        .withColumn(
            "_rn",
            F.row_number().over(window_spec)
        )

        .filter(F.col("_rn") == 1)

        .drop("_rn")

        .withColumn(
            "_processing_timestamp",
            F.current_timestamp()
        )

    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.20 – Implement Silver MERGE

# COMMAND ----------

def process_silver(df):

    merge_delta(

        df,

        silver_table,

        "t.payment_id = s.payment_id",

        "s.source_sequence > t.source_sequence"

    )

# COMMAND ----------

# MAGIC %md
# MAGIC 14. Implement Gold business aggregation
# MAGIC Step 32.21 – Create Gold aggregation function

# COMMAND ----------

def generate_gold(df):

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

# MAGIC %md
# MAGIC Step 32.22 – Recalculate affected dates

# COMMAND ----------

def process_gold(valid_df):

    affected_dates = (

        valid_df

        .select("payment_date")

        .distinct()

    )

    affected_silver_df = (

        spark.table(silver_table)

        .join(
            affected_dates,
            "payment_date",
            "left_semi"
        )

    )

    gold_df = generate_gold(
        affected_silver_df
    )

    merge_delta(

        gold_df,

        gold_table,

        """
        t.payment_date = s.payment_date
        AND t.currency = s.currency
        """,

        "true"

    )

    return gold_df

# COMMAND ----------

# MAGIC %md
# MAGIC 15. Implement data reconciliation
# MAGIC Step 32.23 – Validate Bronze and Quarantine records

# COMMAND ----------

def assert_same_records(expected, actual, message):

    if (

        expected.exceptAll(actual)
        .limit(1).count() > 0

        or

        actual.exceptAll(expected)
        .limit(1).count() > 0

    ):

        raise RuntimeError(message)

# COMMAND ----------

# MAGIC %md
# MAGIC Cell 2 – Quarantine validation function

# COMMAND ----------

def validate_quarantine(rejected_df):

    columns = [
        "source_sequence",
        "_dq_errors"
    ]

    expected = rejected_df.select(*columns)

    actual = (

        spark.table(quarantine_table)

        .join(
            expected.select("source_sequence"),
            "source_sequence",
            "left_semi"
        )

        .select(*columns)

    )

    assert_same_records(
        expected,
        actual,
        "Quarantine reconciliation failed"
    )

    print("Quarantine Validation SUCCESS")

# COMMAND ----------

def validate_bronze(source_df):

    columns = source_df.columns

    actual_df = (

        spark.table(bronze_table)

        .join(

            source_df.select("source_sequence"),

            "source_sequence",

            "left_semi"

        )

        .select(*columns)

    )

    assert_same_records(

        source_df.select(*columns),

        actual_df,

        "Bronze reconciliation failed"

    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.24 – Validate Silver records

# COMMAND ----------

def validate_silver(expected_df):

    columns = [

        "payment_id",
        "policy_id",
        "payment_date",
        "amount",
        "currency",
        "source_sequence"

    ]

    expected = expected_df.select(*columns)

    actual = (

        spark.table(silver_table)

        .join(

            expected.select("payment_id"),

            "payment_id",

            "left_semi"

        )

        .select(*columns)

    )

    assert_same_records(

        expected,

        actual,

        "Silver reconciliation failed"

    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.25 – Validate Gold records

# COMMAND ----------

def validate_gold(expected_df):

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

        .join(

            expected.select(
                "payment_date",
                "currency"
            ),

            ["payment_date", "currency"],

            "left_semi"

        )

        .select(*columns)

    )

    assert_same_records(

        expected,

        actual,

        "Gold reconciliation failed"

    )

# COMMAND ----------

# MAGIC %md
# MAGIC 16. Implement watermark commit
# MAGIC Step 32.26 – Create commit function

# COMMAND ----------

def commit_watermark(lower, upper):

    DeltaTable.forName(

        spark,

        control_table

    ).update(

        condition=(

            (F.col("dataset_name") == dataset_name) &

            (F.col("last_watermark") == lower) &

            (F.col("pending_upper_watermark") == upper)

        ),

        set={

            "last_watermark": F.lit(upper),

            "pending_upper_watermark":
                F.lit(None).cast("long"),

            "pending_source_version":
                F.lit(None).cast("long"),

            "last_run_id": F.lit(run_id),

            "processing_status": F.lit("SUCCESS"),

            "updated_at": F.current_timestamp()

        }

    )

    control = get_control()

    if (

        control["last_watermark"] != upper

        or

        control["pending_upper_watermark"] is not None

    ):

        raise RuntimeError(
            "Watermark commit failed"
        )

# COMMAND ----------

# MAGIC %md
# MAGIC 17. Integrate complete pipeline
# MAGIC Step 32.27 – Create master pipeline function

# COMMAND ----------

def run_pipeline():

    lower = None
    upper = None

    source_count = 0
    valid_count = 0
    rejected_count = 0

    try:

        # 1. Prepare fixed batch

        lower, upper, source_version = prepare_batch()

        if lower == upper:

            print("No new records available")

            return


        # 2. Extract incremental data

        incremental_df = extract_incremental(
            lower,
            upper,
            source_version
        )

        source_count = incremental_df.count()

        if (

            incremental_df

            .groupBy(watermark_column)

            .count()

            .filter(F.col("count") > 1)

            .limit(1).count() > 0

        ):

            raise RuntimeError(
                "Duplicate source sequences"
            )


        # 3. Bronze processing

        process_bronze(incremental_df)

        validate_bronze(incremental_df)

        print("Bronze SUCCESS")


        # 4. Read committed Bronze batch

        bronze_df = (

            spark.table(bronze_table)

            .filter(

                (F.col(watermark_column) > lower) &

                (F.col(watermark_column) <= upper)

            )

        )


        # 5. Data quality validation

        validated_df = validate_data(
            bronze_df
        )

        valid_count = (

            validated_df

            .filter(F.col("_dq_status") == "VALID")

            .count()

        )


        # 6. Quarantine processing

        rejected_df = process_quarantine(
            validated_df
        )

        rejected_count = rejected_df.count()

        validate_quarantine(rejected_df)

        if source_count != valid_count + rejected_count:

            raise RuntimeError(
                "DQ count reconciliation failed"
            )

        print("Data Quality SUCCESS")


        # 7. Silver processing

        silver_df = prepare_silver(
            validated_df
        )

        if silver_df.limit(1).count() > 0:

            process_silver(silver_df)

            validate_silver(silver_df)

            print("Silver SUCCESS")


            # 8. Gold processing

            gold_df = process_gold(silver_df)

            validate_gold(gold_df)

            print("Gold SUCCESS")


        # 9. Audit target validation

        write_audit(

            lower,
            upper,
            source_count,
            valid_count,
            rejected_count,
            "TARGET_VALIDATED"

        )


        # 10. Commit watermark

        commit_watermark(lower, upper)

        print("Watermark Commit SUCCESS")


        # 11. Final execution audit

        write_audit(

            lower,
            upper,
            source_count,
            valid_count,
            rejected_count,

            "SUCCESS_WITH_REJECTIONS"
            if rejected_count > 0
            else "SUCCESS"

        )

        print("Pipeline SUCCESS")


    except Exception as e:

        write_audit(

            lower,
            upper,
            source_count,
            valid_count,
            rejected_count,
            "FAILED",
            str(e)[:4000]

        )

        print("Pipeline FAILED")

        raise

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.28 – Execute initial pipeline

# COMMAND ----------

run_id = str(uuid.uuid4())

run_pipeline()

# COMMAND ----------

# MAGIC %md
# MAGIC 18. Test second incremental batch
# MAGIC Step 32.29 – Generate new and updated records

# COMMAND ----------

incremental_data = [

    ("PAY003", "P103", "2026-12-10", 10000, 6),

    ("PAY006", "P106", "2026-12-11", 8000, 7),

    ("PAY007", "P107", "2026-12-11", -500, 8)

]

incremental_df = spark.createDataFrame(

    incremental_data,

    source_schema

)

incremental_df = (

    incremental_df

    .withColumn(
        "payment_date",
        F.to_date("payment_date")
    )

    .withColumn(
        "amount",
        F.col("amount").cast("decimal(18,2)")
    )

    .withColumn(
        "currency",
        F.lit("SGD")
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.30 – Store incremental source events

# COMMAND ----------

merge_delta(

    incremental_df,

    source_table,

    "t.source_sequence = s.source_sequence"

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.31 – Execute incremental pipeline

# COMMAND ----------

run_id = str(uuid.uuid4())

run_pipeline()

# COMMAND ----------

# MAGIC %md
# MAGIC 19. Verify final output
# MAGIC Step 32.32 – Verify Silver

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     payment_id,
# MAGIC
# MAGIC     payment_date,
# MAGIC
# MAGIC     amount,
# MAGIC
# MAGIC     source_sequence
# MAGIC
# MAGIC FROM insurance_dev.silver.integration_payment
# MAGIC
# MAGIC ORDER BY payment_id;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.33 – Verify Gold

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.gold.integration_payment_kpis
# MAGIC
# MAGIC ORDER BY payment_date;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.34 – Verify Quarantine

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     payment_id,
# MAGIC
# MAGIC     amount,
# MAGIC
# MAGIC     _dq_errors,
# MAGIC
# MAGIC     _quarantine_status
# MAGIC
# MAGIC FROM insurance_dev.quarantine.integration_payment_rejected;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.35 – Verify duplicate records

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     payment_id,
# MAGIC
# MAGIC     COUNT(*) AS duplicate_count
# MAGIC
# MAGIC FROM insurance_dev.silver.integration_payment
# MAGIC
# MAGIC GROUP BY payment_id
# MAGIC
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.36 – Verify watermark

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.integration_watermark;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 32.37 – Verify audit history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.operations.integration_pipeline_audit
# MAGIC
# MAGIC ORDER BY execution_timestamp;

# COMMAND ----------

# MAGIC %md
# MAGIC 20. Test idempotency
# MAGIC Step 32.38 – Execute pipeline again

# COMMAND ----------

run_id = str(uuid.uuid4())

run_pipeline()