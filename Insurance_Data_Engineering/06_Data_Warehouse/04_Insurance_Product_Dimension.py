# Databricks notebook source
# MAGIC %md
# MAGIC Step 36.1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timezone

import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.2 – Define configurations

# COMMAND ----------

source_table = (
    "insurance_dev.bronze.insurance_product_raw"
)

silver_table = (
    "insurance_dev.silver.insurance_product_cleaned"
)

target_table = (
    "insurance_dev.mart.dim_product"
)

audit_table = (
    "insurance_dev.operations.dimension_load_audit"
)

dimension_name = "product"

run_id = str(uuid.uuid4())

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.3 – Verify source and target tables

# COMMAND ----------

for table_name in [source_table, target_table]:

    if not spark.catalog.tableExists(table_name):

        raise RuntimeError(
            f"Table not available: {table_name}"
        )

    print(f"AVAILABLE: {table_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.4 – Read source data

# COMMAND ----------

source_version = (

    spark.sql(
        f"DESCRIBE HISTORY {source_table}"
    )

    .agg(F.max("version"))

    .first()[0]

)

product_df = (

    spark.read

    .format("delta")

    .option("versionAsOf", source_version)

    .table(source_table)

)

display(product_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.5 – Verify actual source columns

# COMMAND ----------

product_df.printSchema()

print(product_df.columns)

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Silver Layer – Data Cleaning and Standardization
# MAGIC Step 36.6 – Identify source column mapping

# COMMAND ----------

required_columns = [

    "product_id",
    "product_name"

]

missing_columns = [

    c for c in required_columns

    if c not in product_df.columns

]

if missing_columns:

    raise RuntimeError(
        f"Missing source columns: {missing_columns}"
    )


category_column = next(

    (
        c for c in ["product_category", "category"]
        if c in product_df.columns
    ),

    None

)


status_column = next(

    (
        c for c in ["product_status", "status"]
        if c in product_df.columns
    ),

    None

)

print("Category column:", category_column)

print("Status column:", status_column)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.7 – Clean product information

# COMMAND ----------

cleaned_df = product_df.select(

    F.trim(
        F.col("product_id")
    ).alias("product_id"),

    F.trim(
        F.col("product_name")
    ).alias("product_name"),

    (
        F.upper(F.trim(F.col(category_column)))

        if category_column

        else F.lit(None).cast("string")

    ).alias("product_category"),

    (
        F.upper(F.trim(F.col(status_column)))

        if status_column

        else F.lit(None).cast("string")

    ).alias("product_status")

)

display(cleaned_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Data Quality Validation
# MAGIC Step 36.8 – Validate mandatory fields

# COMMAND ----------

invalid_df = cleaned_df.filter(

    F.col("product_id").isNull()

    |

    (F.col("product_id") == "")

    |

    F.col("product_name").isNull()

    |

    (F.col("product_name") == "")

)

invalid_count = invalid_df.count()

if invalid_count > 0:

    display(invalid_df)

    raise RuntimeError(
        f"Invalid product records: {invalid_count}"
    )

print("Product Data Quality SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.9 – Remove exact duplicate records

# COMMAND ----------

deduplicated_df = cleaned_df.distinct()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.10 – Validate conflicting product records

# COMMAND ----------

duplicate_df = (

    deduplicated_df

    .groupBy("product_id")

    .count()

    .filter(F.col("count") > 1)

)

if duplicate_df.limit(1).count() > 0:

    display(duplicate_df)

    raise RuntimeError(
        "Conflicting product versions detected"
    )

print("Product Uniqueness Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Write cleaned Product data into Silver
# MAGIC Step 36.11 – Create Silver table

# COMMAND ----------

(

    deduplicated_df.write

    .format("delta")

    .mode("overwrite")

    .saveAsTable(silver_table)

)

print("Silver Product Loading SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.12 – Verify Silver data

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM insurance_dev.silver.insurance_product_cleaned;

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Generate Surrogate Keys
# MAGIC Step 36.13 – Read Silver data

# COMMAND ----------

product_silver_df = spark.table(silver_table)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.14 – Generate deterministic Product Surrogate Key

# COMMAND ----------

dimension_df = (

    product_silver_df

    .withColumn(

        "product_sk",

        F.sha2(

            F.concat(
                F.lit("PRODUCT|"),
                F.col("product_id")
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

display(dimension_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Identify all four processing conditions
# MAGIC Step 36.15 – Read existing Product Dimension

# COMMAND ----------

target_df = spark.table(target_table)

target_count_before = target_df.count()

print(
    "Existing products:",
    target_count_before
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.16 – Validate existing target keys

# COMMAND ----------

for key_column in ["product_id", "product_sk"]:

    invalid_keys = target_df.filter(

        F.col(key_column).isNull()

        |

        (F.trim(F.col(key_column)) == "")

    )

    duplicate_keys = (

        target_df

        .groupBy(key_column)

        .count()

        .filter(F.col("count") > 1)

    )

    if (

        invalid_keys.limit(1).count() > 0

        or

        duplicate_keys.limit(1).count() > 0

    ):

        raise RuntimeError(
            f"Invalid target key: {key_column}"
        )

print("Target Key Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.17 – Identify new products

# COMMAND ----------

new_products_df = (

    dimension_df

    .join(

        target_df.select("product_id"),

        on="product_id",

        how="left_anti"

    )

)

new_count = new_products_df.count()

display(new_products_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.18 – Identify changed products

# COMMAND ----------

comparison_columns = [

    "product_name",

    "product_category",

    "product_status"

]

change_condition = F.lit(False)

for column in comparison_columns:

    change_condition = (

        change_condition

        |

        ~F.col(f"s.{column}").eqNullSafe(

            F.col(f"t.{column}")

        )

    )


matched_df = (

    dimension_df.alias("s")

    .join(

        target_df.alias("t"),

        F.col("s.product_id")
        ==
        F.col("t.product_id"),

        "inner"

    )

)

changed_products_df = (

    matched_df

    .filter(change_condition)

    .select("s.*")

)

changed_count = changed_products_df.count()

display(changed_products_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.19 – Identify unchanged products

# COMMAND ----------

unchanged_products_df = (

    matched_df

    .filter(~change_condition)

    .select("s.*")

)

unchanged_count = unchanged_products_df.count()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.20 – Identify products missing from source batch

# COMMAND ----------

retained_products_df = (

    target_df

    .join(

        dimension_df.select("product_id"),

        on="product_id",

        how="left_anti"

    )

)

retained_count = retained_products_df.count()

display(retained_products_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.21 – Verify classification counts

# COMMAND ----------

source_count = dimension_df.count()

if source_count != (

    new_count

    + changed_count

    + unchanged_count

):

    raise RuntimeError(
        "Source classification mismatch"
    )

print("New:", new_count)

print("Changed:", changed_count)

print("Unchanged:", unchanged_count)

print("Retained:", retained_count)

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Implement SCD Type 1 using Delta MERGE
# MAGIC Step 36.22 – Create staging view

# COMMAND ----------

dimension_df.createOrReplaceTempView(

    "product_dimension_staging"

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.23 – Execute MERGE

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO insurance_dev.mart.dim_product t
# MAGIC
# MAGIC USING product_dimension_staging s
# MAGIC
# MAGIC ON t.product_id = s.product_id
# MAGIC
# MAGIC
# MAGIC WHEN MATCHED AND
# MAGIC (
# MAGIC     NOT (t.product_name <=> s.product_name)
# MAGIC
# MAGIC     OR
# MAGIC
# MAGIC     NOT (t.product_category <=> s.product_category)
# MAGIC
# MAGIC     OR
# MAGIC
# MAGIC     NOT (t.product_status <=> s.product_status)
# MAGIC )
# MAGIC
# MAGIC THEN UPDATE SET
# MAGIC
# MAGIC     t.product_name = s.product_name,
# MAGIC
# MAGIC     t.product_category = s.product_category,
# MAGIC
# MAGIC     t.product_status = s.product_status,
# MAGIC
# MAGIC     t.updated_at = current_timestamp()
# MAGIC
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT
# MAGIC (
# MAGIC     product_sk,
# MAGIC
# MAGIC     product_id,
# MAGIC
# MAGIC     product_name,
# MAGIC
# MAGIC     product_category,
# MAGIC
# MAGIC     product_status,
# MAGIC
# MAGIC     created_at,
# MAGIC
# MAGIC     updated_at
# MAGIC )
# MAGIC
# MAGIC VALUES
# MAGIC (
# MAGIC     s.product_sk,
# MAGIC
# MAGIC     s.product_id,
# MAGIC
# MAGIC     s.product_name,
# MAGIC
# MAGIC     s.product_category,
# MAGIC
# MAGIC     s.product_status,
# MAGIC
# MAGIC     s.created_at,
# MAGIC
# MAGIC     s.updated_at
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Implement post-load validation
# MAGIC Step 36.24 – Validate target record count

# COMMAND ----------

final_df = spark.table(target_table)

target_count_after = final_df.count()

expected_count = (

    target_count_before + new_count

)

if target_count_after != expected_count:

    raise RuntimeError(
        "Target count reconciliation failed"
    )

print("Target Count Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.25 – Validate duplicate business and surrogate keys

# COMMAND ----------

for key_column in ["product_id", "product_sk"]:

    duplicate_df = (

        final_df

        .groupBy(key_column)

        .count()

        .filter(F.col("count") > 1)

    )

    if duplicate_df.limit(1).count() > 0:

        raise RuntimeError(
            f"Duplicate keys: {key_column}"
        )

print("Duplicate Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.26 – Perform source-to-target reconciliation

# COMMAND ----------

compare_columns = [

    "product_id",

    "product_name",

    "product_category",

    "product_status"

]

expected_df = dimension_df.select(
    *compare_columns
)

actual_df = (

    final_df

    .join(

        expected_df.select("product_id"),

        on="product_id",

        how="left_semi"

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
        "Product reconciliation failed"
    )

print("Source Target Reconciliation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC 14. Create reusable Product Dimension loading function
# MAGIC Step 36.27 – Metadata-driven SCD Type 1 MERGE

# COMMAND ----------

def merge_scd_type1(

    source_df,

    target_table,

    business_key,

    surrogate_key,

    update_columns

):

    source_df.createOrReplaceTempView(
        "scd1_staging"
    )

    change_condition = " OR ".join([

        f"NOT (t.`{c}` <=> s.`{c}`)"

        for c in update_columns

    ])

    update_condition = ", ".join([

        f"t.`{c}` = s.`{c}`"

        for c in update_columns

    ])

    insert_columns = [

        business_key,

        surrogate_key,

        *update_columns,

        "created_at",

        "updated_at"

    ]

    insert_names = ", ".join([

        f"`{c}`"

        for c in insert_columns

    ])

    insert_values = ", ".join([

        f"s.`{c}`"

        for c in insert_columns

    ])

    spark.sql(f"""

        MERGE INTO {target_table} t

        USING scd1_staging s

        ON t.`{business_key}` = s.`{business_key}`

        WHEN MATCHED
        AND ({change_condition})

        THEN UPDATE SET

            {update_condition},

            t.updated_at = current_timestamp()

        WHEN NOT MATCHED

        THEN INSERT ({insert_names})

        VALUES ({insert_values})

    """)

    print("SCD Type 1 MERGE SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.28 – Execute reusable function

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.28 – Execute reusable function

# COMMAND ----------

merge_scd_type1(

    source_df=dimension_df,

    target_table=target_table,

    business_key="product_id",

    surrogate_key="product_sk",

    update_columns=[

        "product_name",

        "product_category",

        "product_status"

    ]

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.29 – Store audit information

# COMMAND ----------

audit_data = [

    (

        run_id,

        dimension_name,

        source_table,

        target_table,

        source_version,

        source_count,

        target_count_before,

        new_count,

        changed_count,

        unchanged_count,

        target_count_after,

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

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.30 – Create separate test table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.mart.dim_product_scd1_test
# MAGIC
# MAGIC LIKE insurance_dev.mart.dim_product;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.31 – Create initial test data

# COMMAND ----------

initial_data = [

    ("PR01", "Life Insurance", "LIFE", "ACTIVE"),

    ("PR02", "Health Insurance", "HEALTH", "ACTIVE"),

    ("PR03", "Travel Insurance", "TRAVEL", "ACTIVE")

]

initial_df = spark.createDataFrame(

    initial_data,

    """
    product_id STRING,
    product_name STRING,
    product_category STRING,
    product_status STRING
    """

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.32 – Create reusable surrogate key function

# COMMAND ----------

def prepare_product_dimension(df):

    return (

        df

        .withColumn(

            "product_sk",

            F.sha2(

                F.concat(
                    F.lit("PRODUCT|"),
                    F.col("product_id")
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
# MAGIC Step 36.33 – Load initial test records

# COMMAND ----------

test_table = (

    "insurance_dev.mart.dim_product_scd1_test"

)

product_attributes = [

    "product_name",

    "product_category",

    "product_status"

]

if spark.table(test_table).count() == 0:

    merge_scd_type1(

        prepare_product_dimension(initial_df),

        test_table,

        "product_id",

        "product_sk",

        product_attributes

    )

display(spark.table(test_table))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.34 – Capture existing surrogate key

# COMMAND ----------

old_product_sk = (

    spark.table(test_table)

    .filter(F.col("product_id") == "PR02")

    .select("product_sk")

    .first()[0]

)

print(old_product_sk)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.35 – Create incremental data

# COMMAND ----------

incremental_data = [

    ("PR01", "Life Insurance", "LIFE", "ACTIVE"),

    (
        "PR02",
        "Premium Health Insurance",
        "HEALTH",
        "ACTIVE"
    ),

    ("PR04", "Motor Insurance", "MOTOR", "ACTIVE")

]

incremental_df = spark.createDataFrame(

    incremental_data,

    initial_df.schema

)

incremental_dimension_df = (

    prepare_product_dimension(incremental_df)

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.36 – Execute incremental MERGE

# COMMAND ----------

merge_scd_type1(

    incremental_dimension_df,

    test_table,

    "product_id",

    "product_sk",

    product_attributes

)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.37 – Verify surrogate key preservation

# COMMAND ----------

new_product_sk = (

    spark.table(test_table)

    .filter(F.col("product_id") == "PR02")

    .select("product_sk")

    .first()[0]

)

if old_product_sk != new_product_sk:

    raise RuntimeError(
        "Existing surrogate key changed"
    )

print("Surrogate Key Preservation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.38 – Verify final output

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     product_id,
# MAGIC
# MAGIC     product_name,
# MAGIC
# MAGIC     product_category,
# MAGIC
# MAGIC     product_status,
# MAGIC
# MAGIC     product_sk
# MAGIC
# MAGIC FROM insurance_dev.mart.dim_product_scd1_test
# MAGIC
# MAGIC ORDER BY product_id;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.39 – Test Idempotency

# COMMAND ----------

merge_scd_type1(

    incremental_dimension_df,

    test_table,

    "product_id",

    "product_sk",

    product_attributes

)

if spark.table(test_table).count() != 4:

    raise RuntimeError(
        "Idempotency validation failed"
    )

print("Idempotency Validation SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 36.40 – Verify Delta History
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC insurance_dev.mart.dim_product_scd1_test;