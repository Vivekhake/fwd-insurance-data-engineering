# Databricks notebook source
# MAGIC %md
# MAGIC Step 37.1 – Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timezone

import uuid

run_id = str(uuid.uuid4())

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.2 – Define configurations

# COMMAND ----------

agent_source = "insurance_dev.bronze.agent_raw"

telecaller_source = (
    "insurance_dev.bronze.telecaller_raw"
)

agent_silver = (
    "insurance_dev.silver.agent_cleaned"
)

telecaller_silver = (
    "insurance_dev.silver.telecaller_cleaned"
)

agent_target = "insurance_dev.mart.dim_agent"

telecaller_target = (
    "insurance_dev.mart.dim_telecaller"
)

audit_table = (
    "insurance_dev.operations.dimension_load_audit"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.3 – Verify source tables

# COMMAND ----------

for table_name in [
    agent_source,
    telecaller_source
]:

    if not spark.catalog.tableExists(table_name):

        raise RuntimeError(
            f"Table not available: {table_name}"
        )

    print(f"AVAILABLE: {table_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.4 – Read fixed source snapshots

# COMMAND ----------

def read_delta_snapshot(table_name):

    version = (
        spark.sql(
            f"DESCRIBE HISTORY {table_name}"
        )
        .agg(F.max("version"))
        .first()[0]
    )

    df = (
        spark.read
        .format("delta")
        .option("versionAsOf", version)
        .table(table_name)
    )

    return df, version

# COMMAND ----------

agent_df, agent_version = (
    read_delta_snapshot(agent_source)
)

telecaller_df, telecaller_version = (
    read_delta_snapshot(telecaller_source)
)

agent_df.printSchema()

telecaller_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Silver Layer – Data Cleaning
# MAGIC Step 37.5 – Verify actual source columns

# COMMAND ----------

print("Agent columns:")

print(agent_df.columns)

print("Telecaller columns:")

print(telecaller_df.columns)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.6 – Create reusable column mapping function

# COMMAND ----------

def get_source_column(
    df,
    possible_columns,
    required=False
):

    for column in possible_columns:

        if column in df.columns:

            return F.col(column)

    if required:

        raise RuntimeError(
            f"Missing required columns: "
            f"{possible_columns}"
        )

    return F.lit(None).cast("string")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.7 – Clean Agent data

# COMMAND ----------

agent_cleaned_df = agent_df.select(

    F.trim(
        get_source_column(
            agent_df,
            ["agent_id"],
            True
        )
    ).alias("agent_id"),

    F.initcap(
        F.trim(
            get_source_column(
                agent_df,
                ["agent_name"],
                True
            )
        )
    ).alias("agent_name"),

    F.upper(
        F.trim(
            get_source_column(
                agent_df,
                ["branch", "branch_name"]
            )
        )
    ).alias("branch"),

    F.upper(
        F.trim(
            get_source_column(
                agent_df,
                ["region", "agent_region"]
            )
        )
    ).alias("region"),

    F.upper(
        F.trim(
            get_source_column(
                agent_df,
                ["agent_status", "status"]
            )
        )
    ).alias("agent_status"),

    get_source_column(
        agent_df,
        ["updated_at"]
    ).cast("string").alias("source_updated_at")

)

display(agent_cleaned_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.8 – Clean Telecaller data

# COMMAND ----------

telecaller_cleaned_df = telecaller_df.select(

    F.trim(
        get_source_column(
            telecaller_df,
            ["telecaller_id"],
            True
        )
    ).alias("telecaller_id"),

    F.initcap(
        F.trim(
            get_source_column(
                telecaller_df,
                ["telecaller_name"],
                True
            )
        )
    ).alias("telecaller_name"),

    F.upper(
        F.trim(
            get_source_column(
                telecaller_df,
                ["team", "team_name"]
            )
        )
    ).alias("team"),

    F.upper(
        F.trim(
            get_source_column(
                telecaller_df,
                ["region", "telecaller_region"]
            )
        )
    ).alias("region"),

    F.upper(
        F.trim(
            get_source_column(
                telecaller_df,
                ["telecaller_status", "status"]
            )
        )
    ).alias("telecaller_status")

)

display(telecaller_cleaned_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Implement reusable Data Quality Framework
# MAGIC Step 37.9 – Create validation function

# COMMAND ----------

def validate_master_data(
    df,
    business_key,
    name_column
):

    invalid_df = df.filter(

        F.col(business_key).isNull()

        |

        (F.trim(F.col(business_key)) == "")

        |

        F.col(name_column).isNull()

        |

        (F.trim(F.col(name_column)) == "")

    )

    if invalid_df.limit(1).count() > 0:

        display(invalid_df)

        raise RuntimeError(
            f"Invalid master data: {business_key}"
        )

    duplicate_df = (

        df.groupBy(business_key)

        .count()

        .filter(F.col("count") > 1)

    )

    if duplicate_df.limit(1).count() > 0:

        display(duplicate_df)

        raise RuntimeError(
            f"Conflicting business keys: "
            f"{business_key}"
        )

    print(
        f"{business_key} Validation SUCCESS"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.10 – Remove exact duplicates and validate

# COMMAND ----------

agent_cleaned_df = (
    agent_cleaned_df.distinct()
)

telecaller_cleaned_df = (
    telecaller_cleaned_df.distinct()
)

validate_master_data(

    agent_cleaned_df,

    "agent_id",

    "agent_name"

)

validate_master_data(

    telecaller_cleaned_df,

    "telecaller_id",

    "telecaller_name"

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.11 – Write Silver Tables

# COMMAND ----------

(
    agent_cleaned_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(agent_silver)
)

(
    telecaller_cleaned_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(telecaller_silver)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.12 – Upgrade existing Agent Dimension

# COMMAND ----------

scd2_columns = {

    "effective_start_date": "TIMESTAMP",

    "effective_end_date": "TIMESTAMP",

    "is_active": "BOOLEAN",

    "record_hash": "STRING"

}

existing_columns = spark.table(
    agent_target
).columns

for column_name, data_type in (
    scd2_columns.items()
):

    if column_name not in existing_columns:

        spark.sql(f"""

            ALTER TABLE {agent_target}

            ADD COLUMNS
            (
                {column_name} {data_type}
            )

        """)

print("Agent Dimension Schema Upgrade SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.13 – Verify Agent Dimension structure

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE TABLE insurance_dev.mart.dim_agent;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.14 – Check existing Agent history

# COMMAND ----------

invalid_existing_df = (

    spark.table(agent_target)

    .filter(

        F.col("effective_start_date").isNull()

        |

        F.col("is_active").isNull()

        |

        F.col("record_hash").isNull()

    )

)

if invalid_existing_df.limit(1).count() > 0:

    raise RuntimeError(

        "Existing Agent records require "
        "controlled SCD2 migration"

    )

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Prepare Agent SCD Type 2 data
# MAGIC Step 37.15 – Define tracked columns

# COMMAND ----------

tracked_columns = [

    "agent_name",

    "branch",

    "region",

    "agent_status"

]

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.16 – Generate record hash

# COMMAND ----------

def prepare_agent_source(df):

    return df.withColumn(

        "record_hash",

        F.sha2(

            F.to_json(

                F.struct(*tracked_columns),

                {"ignoreNullFields": "false"}

            ),

            256

        )

    )

# COMMAND ----------

agent_stage_df = prepare_agent_source(

    spark.table(agent_silver)

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.17 – Prepare effective start date

# COMMAND ----------

batch_effective_time = datetime.now(
    timezone.utc
)

agent_stage_df = (

    agent_stage_df

    .withColumn(

        "effective_start_date",

        F.coalesce(

            F.expr(
                "try_cast(source_updated_at "
                "AS TIMESTAMP)"
            ),

            F.lit(batch_effective_time)
            .cast("timestamp")

        )

    )

    .drop("source_updated_at")

)

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Identify new, changed and unchanged Agents
# MAGIC Step 37.18 – Create reusable SCD Type 2 function

# COMMAND ----------

def merge_agent_scd2(
    source_df,
    target_table
):

    target_before, target_version = (
        read_delta_snapshot(target_table)
    )

    active_df = (

        target_before

        .filter(F.col("is_active") == True)

        .select(

            "agent_id",

            F.col("record_hash")
            .alias("target_hash"),

            F.col("effective_start_date")
            .alias("target_start"),

            F.lit(True)
            .alias("target_exists")

        )

    )

    duplicate_active = (

        active_df.groupBy("agent_id")

        .count()

        .filter(F.col("count") > 1)

    )

    if duplicate_active.limit(1).count() > 0:

        raise RuntimeError(
            "Multiple active Agent versions"
        )

    classified_df = (

        source_df

        .join(
            active_df,
            "agent_id",
            "left"
        )

        .withColumn(

            "operation_type",

            F.when(

                F.col("target_exists").isNull(),

                "INSERT"

            )

            .when(

                F.col("effective_start_date")
                < F.col("target_start"),

                "STALE"

            )

            .when(

                F.col("record_hash").eqNullSafe(
                    F.col("target_hash")
                ),

                "UNCHANGED"

            )

            .when(

                F.col("effective_start_date")
                <= F.col("target_start"),

                "CONFLICT"

            )

            .otherwise("UPDATE")

        )

    )

    invalid_df = classified_df.filter(

        F.col("operation_type").isin(
            "STALE",
            "CONFLICT"
        )

    )

    if invalid_df.limit(1).count() > 0:

        display(invalid_df)

        raise RuntimeError(
            "Stale or conflicting Agent changes"
        )

    metrics = {

        row["operation_type"]: row["count"]

        for row in (

            classified_df

            .groupBy("operation_type")

            .count()

            .collect()

        )

    }

    source_columns = source_df.columns

    # Expire existing changed versions

    expire_df = (

        classified_df

        .filter(
            F.col("operation_type") == "UPDATE"
        )

        .select(*source_columns)

        .withColumn(
            "merge_key",
            F.col("agent_id")
        )

        .withColumn(
            "merge_action",
            F.lit("EXPIRE")
        )

    )

    # Insert completely new Agents

    new_df = (

        classified_df

        .filter(
            F.col("operation_type") == "INSERT"
        )

        .select(*source_columns)

        .withColumn(
            "merge_key",
            F.col("agent_id")
        )

        .withColumn(
            "merge_action",
            F.lit("INSERT")
        )

    )

    # Insert new versions of changed Agents

    changed_df = (

        classified_df

        .filter(
            F.col("operation_type") == "UPDATE"
        )

        .select(*source_columns)

        .withColumn(
            "merge_key",
            F.lit(None).cast("string")
        )

        .withColumn(
            "merge_action",
            F.lit("INSERT")
        )

    )

    staged_df = (

        expire_df

        .unionByName(new_df)

        .unionByName(changed_df)

        .withColumn(

            "agent_sk",

            F.sha2(

                F.to_json(

                    F.struct(

                        "agent_id",

                        "effective_start_date"

                    )

                ),

                256

            )

        )

    )

    staged_df.createOrReplaceTempView(
        "agent_scd2_staging"
    )

    spark.sql(f"""

        MERGE INTO {target_table} t

        USING agent_scd2_staging s

        ON t.agent_id = s.merge_key

        AND t.is_active = true

        WHEN MATCHED

        AND s.merge_action = 'EXPIRE'

        AND NOT (
            t.record_hash <=> s.record_hash
        )

        AND s.effective_start_date
            > t.effective_start_date

        THEN UPDATE SET

            t.is_active = false,

            t.effective_end_date =
                s.effective_start_date,

            t.updated_at = current_timestamp()

        WHEN NOT MATCHED

        AND s.merge_action = 'INSERT'

        THEN INSERT
        (
            agent_sk,
            agent_id,
            agent_name,
            branch,
            region,
            agent_status,
            effective_start_date,
            effective_end_date,
            is_active,
            record_hash,
            created_at,
            updated_at
        )

        VALUES
        (
            s.agent_sk,
            s.agent_id,
            s.agent_name,
            s.branch,
            s.region,
            s.agent_status,
            s.effective_start_date,
            NULL,
            true,
            s.record_hash,
            current_timestamp(),
            current_timestamp()
        )

    """)

    return metrics

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.19 – Execute Agent SCD Type 2

# COMMAND ----------

agent_count_before = (
    spark.table(agent_target).count()
)

agent_metrics = merge_agent_scd2(

    agent_stage_df,

    agent_target

)

print(agent_metrics)

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Validate Agent Dimension
# MAGIC Step 37.20 – Create reusable history validation

# COMMAND ----------

def validate_agent_history(df):

    invalid_df = df.filter(

        F.col("agent_sk").isNull()

        |

        F.col("agent_id").isNull()

        |

        F.col("effective_start_date").isNull()

        |

        F.col("is_active").isNull()

        |

        (

            (F.col("is_active") == True)

            &

            F.col("effective_end_date").isNotNull()

        )

        |

        (

            (F.col("is_active") == False)

            &

            F.col("effective_end_date").isNull()

        )

        |

        (

            F.col("effective_end_date")

            <=

            F.col("effective_start_date")

        )

    )

    if invalid_df.limit(1).count() > 0:

        raise RuntimeError(
            "Invalid Agent history"
        )

    duplicate_sk = (

        df.groupBy("agent_sk")

        .count()

        .filter(F.col("count") > 1)

    )

    if duplicate_sk.limit(1).count() > 0:

        raise RuntimeError(
            "Duplicate Agent surrogate keys"
        )

    active_validation = (

        df.groupBy("agent_id")

        .agg(

            F.sum(

                F.when(
                    F.col("is_active") == True,
                    1
                ).otherwise(0)

            ).alias("active_count")

        )

        .filter(F.col("active_count") != 1)

    )

    if active_validation.limit(1).count() > 0:

        raise RuntimeError(
            "Invalid active Agent count"
        )

    window_spec = (

        Window.partitionBy("agent_id")

        .orderBy(
            "effective_start_date",
            "agent_sk"
        )

    )

    overlap_df = (

        df.withColumn(

            "next_start",

            F.lead(
                "effective_start_date"
            ).over(window_spec)

        )

        .filter(

            F.col("next_start").isNotNull()

            &

            (

                F.col("effective_end_date").isNull()

                |

                (

                    F.col("effective_end_date")

                    >

                    F.col("next_start")

                )

            )

        )

    )

    if overlap_df.limit(1).count() > 0:

        raise RuntimeError(
            "Overlapping Agent history"
        )

    print("Agent History Validation SUCCESS")

# COMMAND ----------

agent_final_df = spark.table(agent_target)

validate_agent_history(agent_final_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.21 – Validate Agent record count

# COMMAND ----------

expected_agent_count = (

    agent_count_before

    + agent_metrics.get("INSERT", 0)

    + agent_metrics.get("UPDATE", 0)

)

if agent_final_df.count() != expected_agent_count:

    raise RuntimeError(
        "Agent count reconciliation failed"
    )

print("Agent Count Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.22 – Verify current Agent attributes

# COMMAND ----------

compare_columns = [

    "agent_id",

    *tracked_columns

]

expected_df = agent_stage_df.select(
    *compare_columns
)

actual_df = (

    agent_final_df

    .filter(F.col("is_active") == True)

    .join(

        expected_df.select("agent_id"),

        "agent_id",

        "left_semi"

    )

    .select(*compare_columns)

)

if (

    expected_df.exceptAll(actual_df)
    .limit(1).count() > 0

    or

    actual_df.exceptAll(expected_df)
    .limit(1).count() > 0

):

    raise RuntimeError(
        "Agent reconciliation failed"
    )

print("Agent Reconciliation SUCCESS")

# COMMAND ----------

compare_columns = [

    "agent_id",

    *tracked_columns

]

expected_df = agent_stage_df.select(
    *compare_columns
)

actual_df = (

    agent_final_df

    .filter(F.col("is_active") == True)

    .join(

        expected_df.select("agent_id"),

        "agent_id",

        "left_semi"

    )

    .select(*compare_columns)

)

if (

    expected_df.exceptAll(actual_df)
    .limit(1).count() > 0

    or

    actual_df.exceptAll(expected_df)
    .limit(1).count() > 0

):

    raise RuntimeError(
        "Agent reconciliation failed"
    )

print("Agent Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Telecaller Dimension – SCD Type 1
# MAGIC Step 37.23 – Create Telecaller Dimension Table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.mart.dim_telecaller
# MAGIC (
# MAGIC     telecaller_sk STRING NOT NULL,
# MAGIC
# MAGIC     telecaller_id STRING NOT NULL,
# MAGIC
# MAGIC     telecaller_name STRING,
# MAGIC
# MAGIC     team STRING,
# MAGIC
# MAGIC     region STRING,
# MAGIC
# MAGIC     telecaller_status STRING,
# MAGIC
# MAGIC     created_at TIMESTAMP,
# MAGIC
# MAGIC     updated_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.24 – Generate Telecaller surrogate keys

# COMMAND ----------

telecaller_stage_df = (

    spark.table(telecaller_silver)

    .withColumn(

        "telecaller_sk",

        F.sha2(

            F.concat(

                F.lit("TELECALLER|"),

                F.col("telecaller_id")

            ),

            256

        )

    )

    .withColumn(
        "created_at",
        F.current_timestamp()
    )

    .withColumn(
        "updated_at",
        F.current_timestamp()
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.25 – Identify new and changed Telecallers

# COMMAND ----------

telecaller_before, _ = read_delta_snapshot(
    telecaller_target
)

telecaller_count_before = (
    telecaller_before.count()
)

telecaller_attributes = [

    "telecaller_name",

    "team",

    "region",

    "telecaller_status"

]

change_condition = F.lit(False)

for column in telecaller_attributes:

    change_condition = (

        change_condition

        |

        ~F.col(f"s.{column}").eqNullSafe(
            F.col(f"t.{column}")
        )

    )

matched_df = (

    telecaller_stage_df.alias("s")

    .join(

        telecaller_before.alias("t"),

        F.col("s.telecaller_id")

        ==

        F.col("t.telecaller_id"),

        "inner"

    )

)

telecaller_new_count = (

    telecaller_stage_df

    .join(

        telecaller_before.select(
            "telecaller_id"
        ),

        "telecaller_id",

        "left_anti"

    )

    .count()

)

telecaller_changed_count = (

    matched_df.filter(change_condition)

    .count()

)

telecaller_unchanged_count = (

    matched_df.filter(~change_condition)

    .count()

)

print("New:", telecaller_new_count)

print("Changed:", telecaller_changed_count)

print("Unchanged:", telecaller_unchanged_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.26 – Validate target keys

# COMMAND ----------

for key in [
    "telecaller_id",
    "telecaller_sk"
]:

    duplicate_df = (

        telecaller_before.groupBy(key)

        .count()

        .filter(F.col("count") > 1)

    )

    if duplicate_df.limit(1).count() > 0:

        raise RuntimeError(
            f"Duplicate target key: {key}"
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.27 – Execute SCD Type 1 MERGE

# COMMAND ----------

telecaller_stage_df.createOrReplaceTempView(

    "telecaller_dimension_staging"

)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.mart.dim_telecaller t
# MAGIC
# MAGIC USING telecaller_dimension_staging s
# MAGIC
# MAGIC ON t.telecaller_id = s.telecaller_id
# MAGIC
# MAGIC WHEN MATCHED AND
# MAGIC (
# MAGIC     NOT (
# MAGIC         t.telecaller_name <=> s.telecaller_name
# MAGIC     )
# MAGIC
# MAGIC     OR NOT (t.team <=> s.team)
# MAGIC
# MAGIC     OR NOT (t.region <=> s.region)
# MAGIC
# MAGIC     OR NOT (
# MAGIC         t.telecaller_status
# MAGIC         <=>
# MAGIC         s.telecaller_status
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC THEN UPDATE SET
# MAGIC
# MAGIC     t.telecaller_name = s.telecaller_name,
# MAGIC
# MAGIC     t.team = s.team,
# MAGIC
# MAGIC     t.region = s.region,
# MAGIC
# MAGIC     t.telecaller_status = s.telecaller_status,
# MAGIC
# MAGIC     t.updated_at = current_timestamp()
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.28 – Validate Telecaller Dimension

# COMMAND ----------

telecaller_final_df = spark.table(
    telecaller_target
)

validate_master_data(

    telecaller_final_df,

    "telecaller_id",

    "telecaller_name"

)

expected_count = (

    telecaller_count_before

    + telecaller_new_count

)

if telecaller_final_df.count() != expected_count:

    raise RuntimeError(
        "Telecaller count reconciliation failed"
    )

duplicate_sk = (

    telecaller_final_df

    .groupBy("telecaller_sk")

    .count()

    .filter(F.col("count") > 1)

)

if duplicate_sk.limit(1).count() > 0:

    raise RuntimeError(
        "Duplicate Telecaller surrogate keys"
    )

print("Telecaller Dimension Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.29 – Validate surrogate key preservation

# COMMAND ----------

changed_keys_df = (

    telecaller_before.alias("old")

    .join(

        telecaller_final_df.alias("new"),

        F.col("old.telecaller_id")

        ==

        F.col("new.telecaller_id"),

        "left"

    )

    .filter(

        ~F.col("old.telecaller_sk").eqNullSafe(

            F.col("new.telecaller_sk")

        )

    )

)

if changed_keys_df.limit(1).count() > 0:

    raise RuntimeError(
        "Existing Telecaller surrogate key changed"
    )

print("Surrogate Key Preservation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.30 – Register new dimension strategies

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC UPDATE insurance_dev.operations.dimension_config
# MAGIC
# MAGIC SET
# MAGIC
# MAGIC     scd_type = 'SCD_TYPE_2',
# MAGIC
# MAGIC     source_table =
# MAGIC         'insurance_dev.silver.agent_cleaned'
# MAGIC
# MAGIC WHERE dimension_name = 'agent';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO
# MAGIC insurance_dev.operations.dimension_config t
# MAGIC
# MAGIC USING
# MAGIC (
# MAGIC     SELECT
# MAGIC
# MAGIC         'telecaller' AS dimension_name,
# MAGIC
# MAGIC         'insurance_dev.silver.telecaller_cleaned'
# MAGIC             AS source_table,
# MAGIC
# MAGIC         'insurance_dev.mart.dim_telecaller'
# MAGIC             AS target_table,
# MAGIC
# MAGIC         'telecaller_id' AS business_key,
# MAGIC
# MAGIC         'telecaller_sk' AS surrogate_key,
# MAGIC
# MAGIC         'SCD_TYPE_1' AS scd_type,
# MAGIC
# MAGIC         true AS is_active
# MAGIC
# MAGIC ) s
# MAGIC
# MAGIC ON t.dimension_name = s.dimension_name
# MAGIC
# MAGIC WHEN MATCHED THEN UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.31 – Verify configuration

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     dimension_name,
# MAGIC
# MAGIC     business_key,
# MAGIC
# MAGIC     surrogate_key,
# MAGIC
# MAGIC     scd_type
# MAGIC
# MAGIC FROM insurance_dev.operations.dimension_config;

# COMMAND ----------

# MAGIC %md
# MAGIC 14. Practical Incremental Testing
# MAGIC Actual project data modify kiye bina separate test tables mein Agent branch change test karenge.
# MAGIC Step 37.32 – Create Agent test table

# COMMAND ----------

agent_test_table = (
    "insurance_dev.mart.dim_agent_scd2_test"
)

if not spark.catalog.tableExists(
    agent_test_table
):

    (

        spark.table(agent_target)

        .limit(0)

        .write

        .format("delta")

        .mode("append")

        .saveAsTable(agent_test_table)

    )

# COMMAND ----------

from pyspark.sql import functions as F

agent_test_schema = """
    agent_id STRING,
    agent_name STRING,
    branch STRING,
    region STRING,
    agent_status STRING,
    effective_start_date STRING
"""

initial_data = [
    (
        "A101", "Amit", "BRANCH 01",
        "JURONG", "ACTIVE", "2026-01-01"
    ),
    (
        "A102", "Rahul", "BRANCH 02",
        "TAMPINES", "ACTIVE", "2026-01-01"
    ),
    (
        "A103", "Vijay", "BRANCH 03",
        "WOODLANDS", "ACTIVE", "2026-01-01"
    )
]

initial_df = (
    spark.createDataFrame(
        initial_data,
        agent_test_schema
    )
    .withColumn(
        "effective_start_date",
        F.to_timestamp("effective_start_date")
    )
)

tracked_columns = [
    "agent_name",
    "branch",
    "region",
    "agent_status"
]

initial_df = initial_df.withColumn(
    "record_hash",
    F.sha2(
        F.to_json(
            F.struct(*tracked_columns),
            {"ignoreNullFields": "false"}
        ),
        256
    )
)

display(initial_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.34 – Load initial records

# COMMAND ----------

if spark.table(agent_test_table).count() == 0:

    merge_agent_scd2(

        initial_df,

        agent_test_table

    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.35 – Create incremental Agent data

# COMMAND ----------

incremental_data = [

    (
        "A101", "Amit", "BRANCH 01",
        "JURONG", "ACTIVE", "2026-12-12"
    ),

    (
        "A102", "Rahul", "BRANCH 05",
        "TAMPINES", "ACTIVE", "2026-12-12"
    ),

    (
        "A104", "Rohan", "BRANCH 04",
        "JURONG", "ACTIVE", "2026-12-12"
    )

]

incremental_df = (

    spark.createDataFrame(

        incremental_data,

        agent_test_schema

    )

    .withColumn(

        "effective_start_date",

        F.to_timestamp("effective_start_date")

    )

)

incremental_df = prepare_agent_source(
    incremental_df
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.36 – Execute incremental MERGE

# COMMAND ----------

test_metrics = merge_agent_scd2(

    incremental_df,

    agent_test_table

)

print(test_metrics)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.37 – Verify final Agent history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     agent_id,
# MAGIC
# MAGIC     agent_name,
# MAGIC
# MAGIC     branch,
# MAGIC
# MAGIC     effective_start_date,
# MAGIC
# MAGIC     effective_end_date,
# MAGIC
# MAGIC     is_active
# MAGIC
# MAGIC FROM insurance_dev.mart.dim_agent_scd2_test
# MAGIC
# MAGIC ORDER BY
# MAGIC
# MAGIC     agent_id,
# MAGIC
# MAGIC     effective_start_date;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.38 – Test idempotency

# COMMAND ----------

rerun_metrics = merge_agent_scd2(

    incremental_df,

    agent_test_table

)

print(rerun_metrics)

test_final_df = spark.table(
    agent_test_table
)

validate_agent_history(test_final_df)

if test_final_df.count() != 5:

    raise RuntimeError(
        "Idempotency validation failed"
    )

print("Idempotency Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.39 – Implement historical dimension lookup

# COMMAND ----------

def lookup_agent_history(
    fact_df,
    dimension_df,
    event_date_column
):

    return (

        fact_df.alias("f")

        .join(

            dimension_df.alias("d"),

            (

                F.col("f.agent_id")

                ==

                F.col("d.agent_id")

            )

            &

            (

                F.col(f"f.{event_date_column}")

                >=

                F.col("d.effective_start_date")

            )

            &

            (

                F.col("d.effective_end_date")
                .isNull()

                |

                (

                    F.col(f"f.{event_date_column}")

                    <

                    F.col("d.effective_end_date")

                )

            ),

            "left"

        )

        .select(

            "f.*",

            F.col("d.agent_sk"),

            F.col("d.branch")
            .alias("historical_branch")

        )

    )

# COMMAND ----------

# MAGIC %md
# MAGIC 17. Implement Dimension Load Audit
# MAGIC Step 37.40 – Calculate final metrics

# COMMAND ----------

agent_final_df = spark.table(agent_target)

telecaller_final_df = spark.table(
    telecaller_target
)

agent_active_count = (

    agent_final_df

    .filter(F.col("is_active") == True)

    .count()

)

agent_historical_count = (

    agent_final_df

    .filter(F.col("is_active") == False)

    .count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 37.41 – Store common audit information
# MAGIC Step 35 mein create ki hui dimension_load_audit table reuse karenge.

# COMMAND ----------

audit_data = [

    (

        run_id,

        "agent",

        agent_source,

        agent_target,

        agent_version,

        agent_stage_df.count(),

        agent_count_before,

        agent_metrics.get("INSERT", 0)
        + agent_metrics.get("UPDATE", 0),

        agent_metrics.get("UPDATE", 0),

        agent_metrics.get("UNCHANGED", 0),

        agent_final_df.count(),

        agent_active_count,

        agent_historical_count,

        "SUCCESS",

        datetime.now(timezone.utc)

    ),

    (

        run_id,

        "telecaller",

        telecaller_source,

        telecaller_target,

        telecaller_version,

        telecaller_stage_df.count(),

        telecaller_count_before,

        telecaller_new_count,

        telecaller_changed_count,

        telecaller_unchanged_count,

        telecaller_final_df.count(),

        None,

        None,

        "SUCCESS",

        datetime.now(timezone.utc)

    )

]

audit_df = spark.createDataFrame(

    audit_data,

    spark.table(audit_table).schema

)

(

    audit_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(audit_table)

)

display(audit_df)