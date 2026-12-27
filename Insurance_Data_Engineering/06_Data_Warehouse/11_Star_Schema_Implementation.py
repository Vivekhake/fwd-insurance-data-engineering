# Databricks notebook source
# MAGIC %md
# MAGIC Step 43.6 – Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime, timezone
import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.7 – Define centralized configuration

# COMMAND ----------

catalog = "insurance_dev"

fact_policy = f"{catalog}.mart.fact_policy"

dim_customer = f"{catalog}.mart.dim_customer"
dim_product = f"{catalog}.mart.dim_product"
dim_agent = f"{catalog}.mart.dim_agent"
dim_date = f"{catalog}.mart.dim_date"

star_view = f"{catalog}.mart.vw_policy_star"

audit_table = (
    f"{catalog}.operations.star_schema_audit"
)

run_id = str(uuid.uuid4())

start_time = datetime.now(timezone.utc)

print("Run ID:", run_id)
print("Star Schema configuration completed")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.8 – Validate upstream dependencies

# COMMAND ----------

required_tables = [
    fact_policy,
    dim_customer,
    dim_product,
    dim_agent,
    dim_date
]

missing_tables = []

for table_name in required_tables:

    if spark.catalog.tableExists(table_name):

        print(f"AVAILABLE: {table_name}")

    else:

        missing_tables.append(table_name)

        print(f"MISSING: {table_name}")

if missing_tables:

    raise RuntimeError(
        f"Missing required tables: {missing_tables}"
    )

print("Dependency validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.9 – Read existing Fact and Dimension Tables

# COMMAND ----------

policy_df = spark.table(fact_policy)

customer_df = spark.table(dim_customer)

product_df = spark.table(dim_product)

agent_df = spark.table(dim_agent)

date_df = spark.table(dim_date)

# COMMAND ----------

datasets = {

    "Policy Fact": policy_df,

    "Customer Dimension": customer_df,

    "Product Dimension": product_df,

    "Agent Dimension": agent_df,

    "Date Dimension": date_df
}

for name, df in datasets.items():

    print("=" * 50)

    print("Dataset:", name)

    print("Record count:", df.count())

    df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 3 – Schema and business grain validation
# MAGIC Step 43.10 – Create reusable column validation function

# COMMAND ----------

def validate_columns(df, required_columns, dataset_name):

    missing_columns = [

        column_name

        for column_name in required_columns

        if column_name not in df.columns
    ]

    if missing_columns:

        raise RuntimeError(
            f"{dataset_name}: "
            f"Missing columns {missing_columns}"
        )

    print(f"Schema validation successful: {dataset_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.11 – Validate Fact Table schema

# COMMAND ----------

required_fact_columns = [

    "policy_sk",
    "policy_id",

    "customer_sk",
    "product_sk",
    "agent_sk",

    "start_date_sk",
    "maturity_date_sk",

    "monthly_premium",
    "annual_premium",

    "remaining_maturity_days",
    "policy_age_days",

    "business_policy_status",
    "currency",

    "source_updated_at",
    "reporting_date"
]

validate_columns(

    policy_df,

    required_fact_columns,

    "Policy Fact"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.12 – Validate Dimension Table schemas

# COMMAND ----------

dimension_config = [

    (
        customer_df,

        [
            "customer_sk",
            "customer_id",
            "customer_name",
            "region",
            "is_active"
        ],

        "Customer Dimension"
    ),

    (
        product_df,

        [
            "product_sk",
            "product_id",
            "product_name",
            "product_category"
        ],

        "Product Dimension"
    ),

    (
        agent_df,

        [
            "agent_sk",
            "agent_id",
            "agent_name",
            "branch",
            "region",
            "is_active"
        ],

        "Agent Dimension"
    ),

    (
        date_df,

        [
            "date_sk",
            "full_date",
            "month_number",
            "month_name",
            "quarter_number",
            "year"
        ],

        "Date Dimension"
    )
]

for df, columns, name in dimension_config:

    validate_columns(df, columns, name)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.13 – Create reusable key uniqueness validation

# COMMAND ----------

def validate_unique_key(df, key_column, dataset_name):

    invalid_count = df.filter(

        F.col(key_column).isNull()

        | (
            F.trim(
                F.col(key_column).cast("string")
            ) == ""
        )

    ).count()

    duplicate_count = (

        df.groupBy(key_column)

        .count()

        .filter(F.col("count") > 1)

        .count()
    )

    print("Dataset:", dataset_name)

    print("Key:", key_column)

    print("Invalid keys:", invalid_count)

    print("Duplicate groups:", duplicate_count)

    if invalid_count > 0 or duplicate_count > 0:

        raise RuntimeError(
            f"Key validation failed: {dataset_name}"
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.14 – Validate Fact Table grain

# COMMAND ----------

validate_unique_key(

    policy_df,

    "policy_id",

    "Policy Fact Business Key"
)

validate_unique_key(

    policy_df,

    "policy_sk",

    "Policy Fact Surrogate Key"
)

policy_count = policy_df.count()

if policy_count == 0:

    raise RuntimeError(
        "Policy Fact is empty. "
        "Complete Step 39 recovery before continuing."
    )

print("Policy Fact count:", policy_count)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.15 – Validate Dimension surrogate keys

# COMMAND ----------

key_config = [

    (
        customer_df,
        "customer_sk",
        "Customer Dimension"
    ),

    (
        product_df,
        "product_sk",
        "Product Dimension"
    ),

    (
        agent_df,
        "agent_sk",
        "Agent Dimension"
    ),

    (
        date_df,
        "date_sk",
        "Date Dimension"
    )
]

for df, key, name in key_config:

    validate_unique_key(df, key, name)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 4 – Referential integrity validation
# MAGIC Step 43.16 – Understand foreign key relationships

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.17 – Create reusable referential integrity function

# COMMAND ----------

def validate_foreign_key(

    fact_df,

    dimension_df,

    fact_key,

    dimension_key,

    relationship_name
):

    lookup_df = dimension_df.select(

        F.col(dimension_key).alias(fact_key)

    )

    missing_reference_df = fact_df.join(

        lookup_df,

        fact_key,

        "left_anti"
    )

    missing_count = missing_reference_df.count()

    print("Relationship:", relationship_name)

    print("Missing references:", missing_count)

    if missing_count > 0:

        display(

            missing_reference_df.select(
                "policy_id",
                fact_key
            ).limit(20)
        )

    return missing_count

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.18 – Execute referential integrity validation

# COMMAND ----------

relationship_config = [

    (
        customer_df,
        "customer_sk",
        "customer_sk",
        "Policy -> Customer"
    ),

    (
        product_df,
        "product_sk",
        "product_sk",
        "Policy -> Product"
    ),

    (
        agent_df,
        "agent_sk",
        "agent_sk",
        "Policy -> Agent"
    ),

    (
        date_df,
        "start_date_sk",
        "date_sk",
        "Policy -> Start Date"
    ),

    (
        date_df,
        "maturity_date_sk",
        "date_sk",
        "Policy -> Maturity Date"
    )
]

ri_results = []

for dimension, fact_key, dim_key, name in relationship_config:

    missing_count = validate_foreign_key(

        policy_df,

        dimension,

        fact_key,

        dim_key,

        name
    )

    ri_results.append(
        (name, missing_count)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.19 – Generate referential integrity report

# COMMAND ----------

ri_report_df = spark.createDataFrame(

    ri_results,

    """
    relationship STRING,
    missing_reference_count LONG
    """
)

display(ri_report_df)

total_missing_references = sum(

    count for name, count in ri_results
)

if total_missing_references > 0:

    raise RuntimeError(
        "Star Schema publication blocked. "
        "Missing dimension references detected."
    )

print("Referential integrity validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 5 – Implement Policy Star Schema using PySpark
# MAGIC Step 43.20 – Prepare Customer Dimension lookup

# COMMAND ----------

customer_lookup = customer_df.select(

    "customer_sk",

    "customer_id",

    "customer_name",

    F.col("region").alias("customer_region"),

    F.col("is_active").alias(
        "customer_dimension_is_current"
    )
)

display(customer_lookup.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.21 – Prepare Product Dimension lookup

# COMMAND ----------

product_lookup = product_df.select(

    "product_sk",

    "product_id",

    "product_name",

    "product_category"
)

display(product_lookup)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.22 – Prepare Agent Dimension lookup

# COMMAND ----------

agent_lookup = agent_df.select(

    "agent_sk",

    "agent_id",

    "agent_name",

    F.col("branch").alias("agent_branch"),

    F.col("region").alias("agent_region"),

    F.col("is_active").alias(
        "agent_dimension_is_current"
    )
)

display(agent_lookup.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.23 – Prepare Policy Start Date lookup

# COMMAND ----------

start_date_lookup = date_df.select(

    F.col("date_sk").alias("start_date_sk"),

    F.col("full_date").alias("policy_start_date"),

    F.col("year").alias("start_year"),

    F.col("month_number").alias(
        "start_month_number"
    ),

    F.col("month_name").alias(
        "start_month_name"
    ),

    F.col("quarter_number").alias(
        "start_quarter"
    )
)

display(start_date_lookup.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.24 – Prepare Policy Maturity Date lookup

# COMMAND ----------

maturity_date_lookup = date_df.select(

    F.col("date_sk").alias("maturity_date_sk"),

    F.col("full_date").alias(
        "policy_maturity_date"
    ),

    F.col("year").alias("maturity_year"),

    F.col("month_number").alias(
        "maturity_month_number"
    ),

    F.col("month_name").alias(
        "maturity_month_name"
    ),

    F.col("quarter_number").alias(
        "maturity_quarter"
    )
)

display(maturity_date_lookup.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.25 – Implement Customer Dimension join

# COMMAND ----------

policy_customer_df = policy_df.join(

    customer_lookup,

    "customer_sk",

    "left"
)

assert (

    policy_customer_df.count()

    == policy_count
)

print("Customer Dimension join successful")

display(policy_customer_df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.26 – Implement Product Dimension join

# COMMAND ----------

policy_product_df = policy_customer_df.join(

    F.broadcast(product_lookup),

    "product_sk",

    "left"
)

assert (

    policy_product_df.count()

    == policy_count
)

print("Product Dimension join successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.27 – Implement Agent Dimension join

# COMMAND ----------

policy_agent_df = policy_product_df.join(

    F.broadcast(agent_lookup),

    "agent_sk",

    "left"
)

assert (

    policy_agent_df.count()

    == policy_count
)

print("Agent Dimension join successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.28 – Implement Start Date Dimension join

# COMMAND ----------

policy_start_date_df = policy_agent_df.join(

    start_date_lookup,

    "start_date_sk",

    "left"
)

assert (

    policy_start_date_df.count()

    == policy_count
)

print("Start Date Dimension join successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.29 – Implement Maturity Date Dimension join

# COMMAND ----------

policy_star_df = policy_start_date_df.join(

    maturity_date_lookup,

    "maturity_date_sk",

    "left"
)

assert (

    policy_star_df.count()

    == policy_count
)

print("Maturity Date Dimension join successful")

display(policy_star_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 6 – Star Schema validation
# MAGIC Step 43.30 – Validate final business grain

# COMMAND ----------

validate_unique_key(

    policy_star_df,

    "policy_id",

    "Policy Star Schema"
)

validate_unique_key(

    policy_star_df,

    "policy_sk",

    "Policy Star Schema"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.31 – Validate record counts

# COMMAND ----------

source_count = policy_df.count()

star_count = policy_star_df.count()

print("Fact Table count:", source_count)

print("Star Schema count:", star_count)

print("Difference:", star_count - source_count)

if source_count != star_count:

    raise RuntimeError(
        "Star Schema count reconciliation failed"
    )

print("Count reconciliation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.32 – Validate financial measures

# COMMAND ----------

def calculate_financial_totals(df):

    return (

        df.groupBy("currency")

        .agg(

            F.count("*").alias(
                "total_policies"
            ),

            F.sum("monthly_premium").alias(
                "total_monthly_premium"
            ),

            F.sum("annual_premium").alias(
                "total_annual_premium"
            )
        )
    )

# COMMAND ----------

fact_totals_df = calculate_financial_totals(

    policy_df
)

star_totals_df = calculate_financial_totals(

    policy_star_df
)

print("Fact Table totals")

display(fact_totals_df)

print("Star Schema totals")

display(star_totals_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.33 – Reconcile financial totals

# COMMAND ----------

missing_totals = fact_totals_df.exceptAll(

    star_totals_df

).count()

unexpected_totals = star_totals_df.exceptAll(

    fact_totals_df

).count()

if missing_totals > 0 or unexpected_totals > 0:

    raise RuntimeError(
        "Financial reconciliation failed"
    )

print("Financial reconciliation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.34 – Validate record-level preservation

# COMMAND ----------

original_columns = policy_df.columns

star_fact_projection = policy_star_df.select(

    *original_columns
)

missing_records = policy_df.exceptAll(

    star_fact_projection

).count()

unexpected_records = star_fact_projection.exceptAll(

    policy_df

).count()

if missing_records > 0 or unexpected_records > 0:

    raise RuntimeError(
        "Fact record preservation validation failed"
    )

print("All original Fact records preserved")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 7 – Implement permanent Star Schema SQL View
# MAGIC Step 43.35 – Understand View versus physical table

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.36 – Create permanent Policy Star Schema View

# COMMAND ----------

spark.sql(f"""

CREATE OR REPLACE VIEW {star_view} AS

SELECT

    f.*,

    c.customer_id,

    c.customer_name,

    c.region AS customer_region,

    c.is_active AS customer_dimension_is_current,

    p.product_id,

    p.product_name,

    p.product_category,

    a.agent_id,

    a.agent_name,

    a.branch AS agent_branch,

    a.region AS agent_region,

    a.is_active AS agent_dimension_is_current,

    sd.full_date AS policy_start_date,

    sd.year AS start_year,

    sd.month_number AS start_month_number,

    sd.month_name AS start_month_name,

    sd.quarter_number AS start_quarter,

    md.full_date AS policy_maturity_date,

    md.year AS maturity_year,

    md.month_number AS maturity_month_number,

    md.month_name AS maturity_month_name,

    md.quarter_number AS maturity_quarter

FROM {fact_policy} f

LEFT JOIN {dim_customer} c

    ON f.customer_sk = c.customer_sk

LEFT JOIN {dim_product} p

    ON f.product_sk = p.product_sk

LEFT JOIN {dim_agent} a

    ON f.agent_sk = a.agent_sk

LEFT JOIN {dim_date} sd

    ON f.start_date_sk = sd.date_sk

LEFT JOIN {dim_date} md

    ON f.maturity_date_sk = md.date_sk

""")

print("Policy Star Schema View created successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.37 – Verify permanent View

# COMMAND ----------

spark.sql(f"""

DESCRIBE TABLE EXTENDED {star_view}

""").show(100, truncate=False)

# COMMAND ----------

star_view_df = spark.table(star_view)

display(star_view_df.limit(10))

print("View record count:", star_view_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.38 – Validate PySpark and SQL results

# COMMAND ----------

view_comparison_df = star_view_df.select(

    *policy_star_df.columns
)

difference_1 = policy_star_df.exceptAll(

    view_comparison_df

).count()

difference_2 = view_comparison_df.exceptAll(

    policy_star_df

).count()

assert difference_1 == 0

assert difference_2 == 0

print("PySpark and SQL Star Schema results match")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 8 – Primary and foreign key constraints
# MAGIC Step 43.39 – Understand Data Warehouse relationships

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.40 – Inspect existing constraints

# COMMAND ----------

spark.sql("""

SELECT

    table_name,

    constraint_name,

    constraint_type

FROM insurance_dev.information_schema.table_constraints

WHERE table_schema = 'mart'

AND table_name IN (

    'fact_policy',

    'dim_customer',

    'dim_product',

    'dim_agent',

    'dim_date'

)

ORDER BY table_name

""").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.41 – Register Star Schema relationship metadata

# COMMAND ----------

relationship_table = (

    f"{catalog}.operations.star_schema_relationships"
)

spark.sql(f"""

CREATE TABLE IF NOT EXISTS {relationship_table} (

    model_name STRING,

    fact_table STRING,

    fact_column STRING,

    dimension_table STRING,

    dimension_column STRING,

    relationship_type STRING,

    dimension_role STRING,

    is_active BOOLEAN

)

USING DELTA

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.42 – Prepare relationship configuration

# COMMAND ----------

relationship_records = [

    (
        "POLICY_STAR",
        fact_policy,
        "customer_sk",
        dim_customer,
        "customer_sk",
        "MANY_TO_ONE",
        "CUSTOMER",
        True
    ),

    (
        "POLICY_STAR",
        fact_policy,
        "product_sk",
        dim_product,
        "product_sk",
        "MANY_TO_ONE",
        "PRODUCT",
        True
    ),

    (
        "POLICY_STAR",
        fact_policy,
        "agent_sk",
        dim_agent,
        "agent_sk",
        "MANY_TO_ONE",
        "AGENT",
        True
    ),

    (
        "POLICY_STAR",
        fact_policy,
        "start_date_sk",
        dim_date,
        "date_sk",
        "MANY_TO_ONE",
        "POLICY_START_DATE",
        True
    ),

    (
        "POLICY_STAR",
        fact_policy,
        "maturity_date_sk",
        dim_date,
        "date_sk",
        "MANY_TO_ONE",
        "POLICY_MATURITY_DATE",
        True
    )
]

relationship_schema = """

    model_name STRING,

    fact_table STRING,

    fact_column STRING,

    dimension_table STRING,

    dimension_column STRING,

    relationship_type STRING,

    dimension_role STRING,

    is_active BOOLEAN

"""

relationship_df = spark.createDataFrame(

    relationship_records,

    relationship_schema
)

relationship_df.createOrReplaceTempView(

    "star_relationship_staging"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.43 – Publish relationship metadata using MERGE

# COMMAND ----------

spark.sql(f"""

MERGE INTO {relationship_table} t

USING star_relationship_staging s

ON t.model_name = s.model_name

AND t.fact_table = s.fact_table

AND t.fact_column = s.fact_column

WHEN MATCHED THEN

UPDATE SET *

WHEN NOT MATCHED THEN

INSERT *

""")

display(

    spark.table(relationship_table)

    .filter(
        F.col("model_name") == "POLICY_STAR"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 9 – Business KPI implementation
# MAGIC Step 43.44 – Region-wise Policy performance

# COMMAND ----------

region_kpi_df = (

    star_view_df

    .groupBy(

        "customer_region",

        "currency"
    )

    .agg(

        F.count("*").alias(
            "total_policies"
        ),

        F.sum(

            F.when(

                F.col("business_policy_status")
                == "ACTIVE",

                1

            ).otherwise(0)

        ).alias("active_policies"),

        F.sum(

            F.when(

                F.col("business_policy_status")
                == "LAPSED",

                1

            ).otherwise(0)

        ).alias("lapsed_policies"),

        F.sum("annual_premium").alias(
            "total_annual_premium"
        )
    )
)

display(region_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.45 – Product-wise Policy performance

# COMMAND ----------

product_kpi_df = (

    star_view_df

    .groupBy(

        "product_id",

        "product_name",

        "product_category",

        "currency"
    )

    .agg(

        F.count("*").alias(
            "total_policies"
        ),

        F.sum("annual_premium").alias(
            "total_annual_premium"
        ),

        F.round(

            F.avg("annual_premium"),

            2

        ).alias("average_annual_premium")
    )
)

display(

    product_kpi_df.orderBy(

        "currency",

        F.desc("total_annual_premium")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.46 – Agent-wise Policy performance

# COMMAND ----------

agent_kpi_df = (

    star_view_df

    .groupBy(

        "agent_id",

        "agent_name",

        "agent_branch",

        "currency"
    )

    .agg(

        F.count("*").alias(
            "total_policies"
        ),

        F.sum(

            F.when(

                F.col("business_policy_status")
                == "ACTIVE",

                1

            ).otherwise(0)

        ).alias("active_policies"),

        F.sum("annual_premium").alias(
            "total_annual_premium"
        )
    )
)

display(agent_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.47 – Month-wise Policy analysis

# COMMAND ----------

monthly_policy_kpi_df = (

    star_view_df

    .groupBy(

        "start_year",

        "start_month_number",

        "start_month_name",

        "currency"
    )

    .agg(

        F.count("*").alias(
            "policies_started"
        ),

        F.sum("annual_premium").alias(
            "annualized_premium"
        )
    )

    .orderBy(

        "start_year",

        "start_month_number",

        "currency"
    )
)

display(monthly_policy_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.48 – Policy maturity analysis

# COMMAND ----------

maturity_kpi_df = (

    star_view_df

    .groupBy(

        "maturity_year",

        "maturity_month_number",

        "maturity_month_name",

        "currency"
    )

    .agg(

        F.count("*").alias(
            "scheduled_maturity_policies"
        ),

        F.sum("annual_premium").alias(
            "associated_annual_premium"
        )
    )

    .orderBy(

        "maturity_year",

        "maturity_month_number"
    )
)

display(maturity_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.49 – Customer-wise Policy portfolio

# COMMAND ----------

customer_portfolio_df = (

    star_view_df

    .groupBy(

        "customer_id",

        "currency"
    )

    .agg(

        F.countDistinct("policy_id").alias(
            "total_policies"
        ),

        F.countDistinct("product_id").alias(
            "unique_products"
        ),

        F.sum("annual_premium").alias(
            "total_annual_premium"
        )
    )
)

display(customer_portfolio_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 10 – Gold Layer publication
# MAGIC Step 43.50 – Configure Gold output tables

# COMMAND ----------

gold_outputs = {

    "star_region_policy_kpis":
        region_kpi_df,

    "star_product_policy_kpis":
        product_kpi_df,

    "star_agent_policy_kpis":
        agent_kpi_df,

    "star_monthly_policy_kpis":
        monthly_policy_kpi_df,

    "star_policy_maturity_kpis":
        maturity_kpi_df,

    "star_customer_portfolio":
        customer_portfolio_df
}

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.51 – Validate Gold aggregations

# COMMAND ----------

expected_totals = (

    policy_df

    .groupBy("currency")

    .agg(

        F.count("*").alias(
            "total_policies"
        ),

        F.sum("annual_premium").alias(
            "total_annual_premium"
        )
    )
)

# COMMAND ----------

for name, df in [

    ("Region", region_kpi_df),

    ("Product", product_kpi_df),

    ("Agent", agent_kpi_df),

    ("Customer", customer_portfolio_df)

]:

    actual_totals = (

        df.groupBy("currency")

        .agg(

            F.sum("total_policies").alias(
                "total_policies"
            ),

            F.sum("total_annual_premium").alias(
                "total_annual_premium"
            )
        )
    )

    assert (

        expected_totals.exceptAll(
            actual_totals
        ).count() == 0
    )

    assert (

        actual_totals.exceptAll(
            expected_totals
        ).count() == 0
    )

    print(f"{name} KPI reconciliation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.52 – Publish Gold tables

# COMMAND ----------

for table_name, df in gold_outputs.items():

    target_table = (

        f"{catalog}.gold.{table_name}"
    )

    (

        df.write

        .format("delta")

        .mode("overwrite")

        .saveAsTable(target_table)
    )

    print(f"Gold table published: {target_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.53 – Validate published Gold tables

# COMMAND ----------

for table_name, source_df in gold_outputs.items():

    target_table = (

        f"{catalog}.gold.{table_name}"
    )

    target_df = spark.table(target_table).select(

        *source_df.columns
    )

    assert (

        source_df.exceptAll(
            target_df
        ).count() == 0
    )

    assert (

        target_df.exceptAll(
            source_df
        ).count() == 0
    )

    print(f"Gold validation successful: {table_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 11 – Performance optimization
# MAGIC Step 43.54 – Analyse Spark execution plan

# COMMAND ----------

policy_star_df.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.55 – Demonstrate column pruning

# COMMAND ----------

selected_columns_df = spark.table(

    star_view

).select(

    "policy_id",

    "product_name",

    "annual_premium",

    "currency"
)

selected_columns_df.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.56 – Demonstrate predicate pushdown

# COMMAND ----------

active_policy_df = (

    spark.table(star_view)

    .filter(

        F.col("business_policy_status")
        == "ACTIVE"
    )

    .select(

        "policy_id",

        "customer_region",

        "annual_premium",

        "currency"
    )
)

active_policy_df.explain("formatted")

display(active_policy_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.59 – Capture Gold table versions before rerun

# COMMAND ----------

gold_versions = {}

for table_name in gold_outputs:

    target_table = (

        f"{catalog}.gold.{table_name}"
    )

    version = (

        spark.sql(
            f"DESCRIBE HISTORY {target_table}"
        )

        .select("version")

        .orderBy(F.desc("version"))

        .first()[0]
    )

    gold_versions[target_table] = version

print(gold_versions)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.60 – Rerun Gold publication

# COMMAND ----------

for table_name, df in gold_outputs.items():

    target_table = (

        f"{catalog}.gold.{table_name}"
    )

    (

        df.write

        .format("delta")

        .mode("overwrite")

        .saveAsTable(target_table)
    )

    print(f"Rerun completed: {target_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.61 – Validate logical idempotency

# COMMAND ----------

for table_name, version in gold_versions.items():

    before_df = (

        spark.read

        .option("versionAsOf", version)

        .table(table_name)
    )

    after_df = spark.table(table_name).select(

        *before_df.columns
    )

    assert before_df.count() == after_df.count()

    assert (

        before_df.exceptAll(
            after_df
        ).count() == 0
    )

    assert (

        after_df.exceptAll(
            before_df
        ).count() == 0
    )

    print(f"Idempotency successful: {table_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 13 – Audit logging and monitoring
# MAGIC Step 43.62 – Create Star Schema audit table

# COMMAND ----------

spark.sql(f"""

CREATE TABLE IF NOT EXISTS {audit_table} (

    run_id STRING,

    model_name STRING,

    fact_table STRING,

    star_view STRING,

    source_count BIGINT,

    star_count BIGINT,

    missing_reference_count BIGINT,

    duplicate_count BIGINT,

    gold_tables_published INT,

    processing_status STRING,

    execution_seconds DOUBLE,

    execution_timestamp TIMESTAMP

)

USING DELTA

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.63 – Prepare audit records

# COMMAND ----------

end_time = datetime.now(timezone.utc)

execution_seconds = (

    end_time - start_time

).total_seconds()

duplicate_count = (

    star_view_df

    .groupBy("policy_id")

    .count()

    .filter(F.col("count") > 1)

    .count()
)

audit_records = [

    (

        run_id,

        "POLICY_STAR",

        fact_policy,

        star_view,

        source_count,

        star_count,

        total_missing_references,

        duplicate_count,

        len(gold_outputs),

        "SUCCESS",

        execution_seconds
    )
]

audit_schema = """

    run_id STRING,

    model_name STRING,

    fact_table STRING,

    star_view STRING,

    source_count LONG,

    star_count LONG,

    missing_reference_count LONG,

    duplicate_count LONG,

    gold_tables_published INT,

    processing_status STRING,

    execution_seconds DOUBLE

"""

audit_df = (

    spark.createDataFrame(

        audit_records,

        audit_schema
    )

    .withColumn(

        "execution_timestamp",

        F.current_timestamp()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.64 – Publish audit records

# COMMAND ----------

(

    audit_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(audit_table)
)

print("Star Schema audit published successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.65 – Verify audit output

# COMMAND ----------

display(

    spark.table(audit_table)

    .filter(

        F.col("run_id") == run_id
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 14 – Error handling and recovery
# MAGIC Step 43.66 – Handle common production failures

# COMMAND ----------

# MAGIC %md
# MAGIC Step 43.67 – Recovery execution strategy

# COMMAND ----------

# MAGIC %md
# MAGIC If Star Schema execution fails, do not delete existing Fact Tables, Dimension Tables or historical audit records.
# MAGIC Failed phase	Restart from
# MAGIC Schema validation	Step 43.10
# MAGIC Key uniqueness validation	Step 43.13
# MAGIC Referential integrity	Step 43.16
# MAGIC Dimension joins	Step 43.20
# MAGIC Financial reconciliation	Step 43.30
# MAGIC View creation	Step 43.35
# MAGIC Gold publication	Step 43.50
# MAGIC Idempotency validation	Step 43.59
# MAGIC Audit publication	Step 43.62