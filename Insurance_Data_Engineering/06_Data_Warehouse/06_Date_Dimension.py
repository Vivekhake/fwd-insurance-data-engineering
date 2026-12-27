# Databricks notebook source
# MAGIC %md
# MAGIC 38.6 Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime, timezone
import uuid

run_id = str(uuid.uuid4())

# COMMAND ----------

# MAGIC %md
# MAGIC 38.7 Define configuration

# COMMAND ----------

target_table = "insurance_dev.mart.dim_date"

start_date = "1990-01-01"

end_date = "2050-12-31"

fiscal_start_month = 1

# COMMAND ----------

# MAGIC %md
# MAGIC 38.8 Validate date range

# COMMAND ----------

from datetime import date

start = date.fromisoformat(start_date)

end = date.fromisoformat(end_date)

if start > end:
    raise RuntimeError("Invalid date range")

if not 1 <= fiscal_start_month <= 12:
    raise RuntimeError("Invalid fiscal start month")

expected_count = (end - start).days + 1

print("Expected dates:", expected_count)

# COMMAND ----------

# MAGIC %md
# MAGIC 38.9 Generate calendar dates

# COMMAND ----------

date_df = spark.sql(f"""

    SELECT EXPLODE(

        SEQUENCE(

            DATE '{start_date}',

            DATE '{end_date}',

            INTERVAL 1 DAY

        )

    ) AS full_date

""")

# COMMAND ----------

display(date_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 38.10 Generate Date surrogate key

# COMMAND ----------

date_df = date_df.withColumn(

    "date_sk",

    F.date_format(

        F.col("full_date"),

        "yyyyMMdd"

    ).cast("int")

)

# COMMAND ----------

# MAGIC %md
# MAGIC 38.11 Generate day-related attributes

# COMMAND ----------

date_df = (

    date_df

    .withColumn(
        "day_of_month",
        F.dayofmonth("full_date")
    )

    .withColumn(
        "day_name",
        F.date_format("full_date", "EEEE")
    )

    .withColumn(
        "day_of_week",
        F.dayofweek("full_date")
    )

    .withColumn(
        "day_of_year",
        F.dayofyear("full_date")
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 38.12 Generate week-related attributes

# COMMAND ----------

date_df = (

    date_df

    .withColumn(
        "week_of_year",
        F.weekofyear("full_date")
    )

    .withColumn(
        "week_start_date",
        F.to_date(
            F.date_trunc("week", "full_date")
        )
    )

    .withColumn(
        "week_end_date",
        F.date_add("week_start_date", 6)
    )

    .withColumn(
        "iso_week_year",
        F.year(
            F.date_add("week_start_date", 3)
        )
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 38.13 Generate month-related attributes

# COMMAND ----------

date_df = (

    date_df

    .withColumn(
        "month_number",
        F.month("full_date")
    )

    .withColumn(
        "month_name",
        F.date_format("full_date", "MMMM")
    )

    .withColumn(
        "month_start_date",
        F.trunc("full_date", "month")
    )

    .withColumn(
        "month_end_date",
        F.last_day("full_date")
    )

    .withColumn(
        "year_month",
        F.date_format("full_date", "yyyy-MM")
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 38.14 Generate quarter-related attributes

# COMMAND ----------

date_df = (

    date_df

    .withColumn(
        "quarter_number",
        F.quarter("full_date")
    )

    .withColumn(
        "quarter_name",
        F.concat(
            F.lit("Q"),
            F.col("quarter_number")
        )
    )

    .withColumn(
        "year_quarter",
        F.concat(
            F.year("full_date"),
            F.lit("-Q"),
            F.col("quarter_number")
        )
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 38.15 Generate year-related attributes

# COMMAND ----------

date_df = (

    date_df

    .withColumn(
        "year",
        F.year("full_date")
    )

    .withColumn(
        "year_start_date",
        F.trunc("full_date", "year")
    )

    .withColumn(
        "year_end_date",
        F.date_sub(
            F.add_months("year_start_date", 12),
            1
        )
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 38.16 Generate weekend and month-end indicators

# COMMAND ----------

date_df = (

    date_df

    .withColumn(

        "is_weekend",

        F.dayofweek("full_date").isin(1, 7)

    )

    .withColumn(

        "is_month_end",

        F.col("full_date") ==
        F.col("month_end_date")

    )

    .withColumn(

        "is_year_end",

        F.col("full_date") ==
        F.col("year_end_date")

    )

    .withColumn(

        "is_month_start",

        F.col("full_date") ==
        F.col("month_start_date")

    )

    .withColumn(

        "is_weekday",

        ~F.col("is_weekend")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 38.17 Generate fiscal year and fiscal quarter

# COMMAND ----------

date_df = (

    date_df

    .withColumn(

        "fiscal_year",

        F.when(

            F.month("full_date") >=
            fiscal_start_month,

            F.year("full_date")

        ).otherwise(

            F.year("full_date") - 1

        )

    )

    .withColumn(

        "fiscal_month",

        F.pmod(

            F.month("full_date") -
            F.lit(fiscal_start_month),

            F.lit(12)

        ) + 1

    )

    .withColumn(

        "fiscal_quarter",

        F.ceil(

            F.col("fiscal_month") / 3

        ).cast("int")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 38.18 Generate leap year indicator

# COMMAND ----------

date_df = date_df.withColumn(

    "is_leap_year",

    (
        (F.col("year") % 400 == 0)

        |

        (
            (F.col("year") % 4 == 0)

            &

            (F.col("year") % 100 != 0)
        )
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC 38.19 Validate record count

# COMMAND ----------

actual_count = date_df.count()

if actual_count != expected_count:

    raise RuntimeError(

        f"Expected {expected_count}, "
        f"received {actual_count}"

    )

print("Record count validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC 38.20 Validate surrogate key uniqueness

# COMMAND ----------

duplicate_keys = (

    date_df

    .groupBy("date_sk")

    .count()

    .filter(F.col("count") > 1)

)

if duplicate_keys.count() > 0:

    raise RuntimeError(
        "Duplicate date keys found"
    )

print("Surrogate key validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC 38.21 Validate mandatory columns

# COMMAND ----------

invalid_records = date_df.filter(

    F.col("date_sk").isNull()

    |

    F.col("full_date").isNull()

)

if invalid_records.count() > 0:

    raise RuntimeError(
        "Invalid Date Dimension records"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 38.22 Validate missing dates

# COMMAND ----------

from pyspark.sql.window import Window

date_window = Window.orderBy("full_date")

date_validation_df = (

    date_df

    .withColumn(

        "previous_date",

        F.lag("full_date").over(date_window)

    )

    .withColumn(

        "date_difference",

        F.datediff(

            "full_date",

            "previous_date"

        )

    )

)

# COMMAND ----------

missing_dates = date_validation_df.filter(

    F.col("previous_date").isNotNull()

    &

    (F.col("date_difference") != 1)

)

if missing_dates.count() > 0:

    raise RuntimeError(
        "Missing or duplicate calendar dates"
    )

print("Calendar continuity validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC 38.23 Display final schema

# COMMAND ----------

date_df.printSchema()

display(date_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 38.24 Upgrade the existing Date Dimension schema

# COMMAND ----------

target_columns = spark.table(
    target_table
).columns

for field in date_df.schema.fields:

    if field.name not in target_columns:

        column_name = field.name

        data_type = field.dataType.simpleString()

        spark.sql(f"""

            ALTER TABLE {target_table}

            ADD COLUMNS (

                {column_name} {data_type}

            )

        """)

        print(f"Added column: {column_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC 38.25 Create staging view

# COMMAND ----------

date_df.createOrReplaceTempView(

    "date_dimension_staging"

)

# COMMAND ----------

# MAGIC %md
# MAGIC 38.26 Implement dynamic Delta MERGE

# COMMAND ----------

update_columns = [

    c for c in date_df.columns

    if c != "date_sk"

]

update_condition = " OR ".join(

    [

        f"NOT (t.{c} <=> s.{c})"

        for c in update_columns

    ]

)

update_expression = ", ".join(

    [

        f"t.{c} = s.{c}"

        for c in update_columns

    ]

)

insert_columns = ", ".join(date_df.columns)

insert_values = ", ".join(

    [f"s.{c}" for c in date_df.columns]

)

# COMMAND ----------

# MAGIC %md
# MAGIC Execute MERGE:

# COMMAND ----------

spark.sql(f"""

    MERGE INTO {target_table} AS t

    USING date_dimension_staging AS s

    ON t.date_sk = s.date_sk

    WHEN MATCHED

    AND ({update_condition})

    THEN UPDATE SET

        {update_expression}

    WHEN NOT MATCHED

    THEN INSERT ({insert_columns})

    VALUES ({insert_values})

""")

# COMMAND ----------

# MAGIC %md
# MAGIC 38.27 Verify target table

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.mart.dim_date
# MAGIC WHERE full_date = '2026-12-15';

# COMMAND ----------

# MAGIC %md
# MAGIC 38.28 Perform target reconciliation

# COMMAND ----------

target_df = spark.table(target_table)

target_range_df = target_df.filter(

    F.col("full_date").between(

        start_date,

        end_date

    )

)

source_check = date_df.select(
    *date_df.columns
)

target_check = target_range_df.select(
    *date_df.columns
)

difference_count = (

    source_check.exceptAll(target_check).count()

    +

    target_check.exceptAll(source_check).count()

)

if difference_count > 0:

    raise RuntimeError(
        "Date Dimension reconciliation failed"
    )

print("Source and target reconciliation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate target key uniqueness:

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT date_sk, COUNT(*) AS total
# MAGIC FROM insurance_dev.mart.dim_date
# MAGIC GROUP BY date_sk
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# MAGIC %md
# MAGIC 38.29 Understand with a Policy Fact example

# COMMAND ----------

# MAGIC %md
# MAGIC 38.30 Implement Role-Playing Dimension lookup

# COMMAND ----------

policy_df = spark.table(

    "insurance_dev.silver.policy_transformed"

)

# COMMAND ----------

# MAGIC %md
# MAGIC Read Date Dimension:

# COMMAND ----------

date_dimension_df = spark.table(

    "insurance_dev.mart.dim_date"

).select(

    "date_sk",

    "full_date"

)

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare start date lookup:

# COMMAND ----------

start_date_lookup = date_dimension_df.select(

    F.col("full_date").alias("start_date"),

    F.col("date_sk").alias("start_date_sk")

)

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare maturity date lookup:

# COMMAND ----------

maturity_date_lookup = date_dimension_df.select(

    F.col("full_date").alias("maturity_date"),

    F.col("date_sk").alias("maturity_date_sk")

)

# COMMAND ----------

# MAGIC %md
# MAGIC Perform both joins:

# COMMAND ----------

policy_date_df = (

    policy_df

    .join(

        F.broadcast(start_date_lookup),

        "start_date",

        "left"

    )

    .join(

        F.broadcast(maturity_date_lookup),

        "maturity_date",

        "left"

    )

)

# COMMAND ----------

display(

    policy_date_df.select(

        "policy_id",

        "start_date",

        "start_date_sk",

        "maturity_date",

        "maturity_date_sk",

        "annual_premium"

    )

)

# COMMAND ----------

policy_date_df.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC 38.31 Validate missing date references

# COMMAND ----------

unmatched_dates = policy_date_df.filter(

    (

        F.col("start_date").isNotNull()

        &

        F.col("start_date_sk").isNull()

    )

    |

    (

        F.col("maturity_date").isNotNull()

        &

        F.col("maturity_date_sk").isNull()

    )

)

# COMMAND ----------

if unmatched_dates.count() > 0:

    display(unmatched_dates)

    raise RuntimeError(
        "Date Dimension coverage is incomplete"
    )

assert policy_df.count() == policy_date_df.count()

print("Date lookup validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC 38.32 Month-wise policy sales

# COMMAND ----------

policy_date_df.createOrReplaceTempView(

    "policy_date_test"

)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     d.year,
# MAGIC
# MAGIC     d.month_number,
# MAGIC
# MAGIC     d.month_name,
# MAGIC
# MAGIC     p.currency,
# MAGIC
# MAGIC     COUNT(DISTINCT p.policy_id) AS total_policies,
# MAGIC
# MAGIC     SUM(p.annual_premium) AS annual_premium
# MAGIC
# MAGIC FROM policy_date_test p
# MAGIC
# MAGIC INNER JOIN insurance_dev.mart.dim_date d
# MAGIC
# MAGIC     ON p.start_date_sk = d.date_sk
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     d.year,
# MAGIC
# MAGIC     d.month_number,
# MAGIC
# MAGIC     d.month_name,
# MAGIC
# MAGIC     p.currency
# MAGIC
# MAGIC ORDER BY
# MAGIC
# MAGIC     d.year,
# MAGIC
# MAGIC     d.month_number;

# COMMAND ----------

# MAGIC %md
# MAGIC 38.33 Upcoming maturity year-wise analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     d.year AS maturity_year,
# MAGIC
# MAGIC     p.currency,
# MAGIC
# MAGIC     COUNT(DISTINCT p.policy_id) AS total_policies,
# MAGIC
# MAGIC     SUM(p.annual_premium) AS annual_premium
# MAGIC
# MAGIC FROM policy_date_test p
# MAGIC
# MAGIC INNER JOIN insurance_dev.mart.dim_date d
# MAGIC
# MAGIC     ON p.maturity_date_sk = d.date_sk
# MAGIC
# MAGIC WHERE d.full_date >= CURRENT_DATE()
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     d.year,
# MAGIC
# MAGIC     p.currency
# MAGIC
# MAGIC ORDER BY maturity_year;

# COMMAND ----------

# MAGIC %md
# MAGIC 38.34 Create Date Dimension audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.date_dimension_audit
# MAGIC (
# MAGIC
# MAGIC     run_id STRING,
# MAGIC
# MAGIC     start_date DATE,
# MAGIC
# MAGIC     end_date DATE,
# MAGIC
# MAGIC     fiscal_start_month INT,
# MAGIC
# MAGIC     expected_count BIGINT,
# MAGIC
# MAGIC     actual_count BIGINT,
# MAGIC
# MAGIC     target_count BIGINT,
# MAGIC
# MAGIC     column_count INT,
# MAGIC
# MAGIC     processing_status STRING,
# MAGIC
# MAGIC     execution_timestamp TIMESTAMP
# MAGIC
# MAGIC )
# MAGIC
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC 38.35 Write audit records

# COMMAND ----------

audit_table = (

    "insurance_dev.operations."

    "date_dimension_audit"

)

audit_data = [

    (

        run_id,

        start,

        end,

        fiscal_start_month,

        expected_count,

        actual_count,

        spark.table(target_table).count(),

        len(date_df.columns),

        "SUCCESS",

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
# MAGIC 38.36 Verify final audit output

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.operations.date_dimension_audit
# MAGIC ORDER BY execution_timestamp DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC 38.37 Test idempotency

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY insurance_dev.mart.dim_date;

# COMMAND ----------

# MAGIC %md
# MAGIC 38.38 Test future date extension

# COMMAND ----------

end_date = "2060-12-31"