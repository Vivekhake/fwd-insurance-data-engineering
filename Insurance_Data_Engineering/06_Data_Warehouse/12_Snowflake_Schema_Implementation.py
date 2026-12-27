# Databricks notebook source
# MAGIC %md
# MAGIC Step 44.7 – Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime, timezone
import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.8 – Define centralized configuration

# COMMAND ----------

catalog = "insurance_dev"

# Existing tables

fact_policy = f"{catalog}.mart.fact_policy"

dim_customer = f"{catalog}.mart.dim_customer"
dim_product = f"{catalog}.mart.dim_product"
dim_agent = f"{catalog}.mart.dim_agent"
dim_date = f"{catalog}.mart.dim_date"

star_view = f"{catalog}.mart.vw_policy_star"

# New normalized dimensions

dim_geography = f"{catalog}.mart.dim_geography"

dim_category = (
    f"{catalog}.mart.dim_product_category"
)

dim_branch = f"{catalog}.mart.dim_agent_branch"

# Snowflake dimensions

dim_customer_sf = f"{catalog}.mart.dim_customer_sf"
dim_product_sf = f"{catalog}.mart.dim_product_sf"
dim_agent_sf = f"{catalog}.mart.dim_agent_sf"

# Analytical view

snowflake_view = (
    f"{catalog}.mart.vw_policy_snowflake"
)

# Audit table

audit_table = (
    f"{catalog}.operations.snowflake_schema_audit"
)

run_id = str(uuid.uuid4())

start_time = datetime.now(timezone.utc)

print("Run ID:", run_id)

print("Configuration completed successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.9 – Validate upstream dependencies

# COMMAND ----------

required_tables = [

    fact_policy,
    dim_customer,
    dim_product,
    dim_agent,
    dim_date,
    star_view
]

missing_tables = []

for table in required_tables:

    if spark.catalog.tableExists(table):

        print(f"AVAILABLE: {table}")

    else:

        missing_tables.append(table)

if missing_tables:

    raise RuntimeError(
        f"Missing required tables: {missing_tables}"
    )

print("Dependency validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.10 – Read existing tables

# COMMAND ----------

policy_df = spark.table(fact_policy)

customer_df = spark.table(dim_customer)

product_df = spark.table(dim_product)

agent_df = spark.table(dim_agent)

date_df = spark.table(dim_date)

star_df = spark.table(star_view)

# COMMAND ----------

datasets = {

    "Policy Fact": policy_df,

    "Customer Dimension": customer_df,

    "Product Dimension": product_df,

    "Agent Dimension": agent_df,

    "Date Dimension": date_df
}

for name, df in datasets.items():

    print("=" * 60)

    print("Dataset:", name)

    print("Count:", df.count())

    df.printSchema()

    display(df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 3 – Source validation and reusable utilities
# MAGIC Step 44.11 – Validate required source columns

# COMMAND ----------

def validate_columns(df, columns, dataset_name):

    missing = [

        c for c in columns

        if c not in df.columns
    ]

    if missing:

        raise RuntimeError(

            f"{dataset_name}: "

            f"Missing columns: {missing}"
        )

    print(f"Schema validation successful: {dataset_name}")

# COMMAND ----------

validate_columns(

    customer_df,

    [
        "customer_sk",
        "customer_id",
        "customer_name",
        "region",
        "is_active",
        "effective_start_date",
        "effective_end_date"
    ],

    "Customer Dimension"
)

validate_columns(

    product_df,

    [
        "product_sk",
        "product_id",
        "product_name",
        "product_category"
    ],

    "Product Dimension"
)

validate_columns(

    agent_df,

    [
        "agent_sk",
        "agent_id",
        "agent_name",
        "branch",
        "region",
        "is_active",
        "effective_start_date",
        "effective_end_date"
    ],

    "Agent Dimension"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.12 – Create reusable uniqueness validation

# COMMAND ----------

def validate_unique_key(df, key, name):

    invalid_count = df.filter(

        F.col(key).isNull()

        | (
            F.trim(
                F.col(key).cast("string")
            ) == ""
        )

    ).count()

    duplicate_count = (

        df.groupBy(key)

        .count()

        .filter(F.col("count") > 1)

        .count()
    )

    print("Dataset:", name)

    print("Invalid keys:", invalid_count)

    print("Duplicate groups:", duplicate_count)

    if invalid_count > 0 or duplicate_count > 0:

        raise RuntimeError(
            f"Key validation failed: {name}"
        )

# COMMAND ----------

validate_unique_key(
    customer_df,
    "customer_sk",
    "Customer Dimension"
)

validate_unique_key(
    product_df,
    "product_sk",
    "Product Dimension"
)

validate_unique_key(
    agent_df,
    "agent_sk",
    "Agent Dimension"
)

validate_unique_key(
    policy_df,
    "policy_id",
    "Policy Fact"
)

validate_unique_key(
    date_df,
    "date_sk",
    "Date Dimension"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.13 – Create deterministic surrogate key function

# COMMAND ----------

def generate_surrogate_key(prefix, columns):

    return F.sha2(

        F.to_json(

            F.struct(

                F.lit(prefix).alias("entity_type"),

                *[F.col(c) for c in columns]
            ),

            {"ignoreNullFields": "false"}
        ),

        256
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 4 – Geography Dimension implementation
# MAGIC Step 44.14 – Analyse existing geographical information

# COMMAND ----------

display(

    customer_df

    .groupBy("region")

    .count()

    .orderBy(F.desc("count"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.15 – Extract unique geographical attributes

# COMMAND ----------

geography_df = (

    customer_df

    .select(

        F.col("region")

        .cast("string")

        .alias("region_name")
    )

    .distinct()
)

display(geography_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.16 – Generate Geography surrogate key

# COMMAND ----------

geography_df = geography_df.withColumn(

    "geography_sk",

    generate_surrogate_key(

        "GEOGRAPHY",

        ["region_name"]
    )
)

geography_df = geography_df.select(

    "geography_sk",

    "region_name"
)

display(geography_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.17 – Validate Geography Dimension

# COMMAND ----------

validate_unique_key(

    geography_df,

    "geography_sk",

    "Geography Dimension"
)

expected_count = (

    customer_df

    .select("region")

    .distinct()

    .count()
)

assert geography_df.count() == expected_count

print("Geography Dimension validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.18 – Create Geography Delta Table

# COMMAND ----------

spark.sql(f"""

CREATE TABLE IF NOT EXISTS {dim_geography} (

    geography_sk STRING NOT NULL,

    region_name STRING,

    created_at TIMESTAMP

)

USING DELTA

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 5 – Product Category Dimension implementation
# MAGIC Step 44.19 – Analyse Product Categories

# COMMAND ----------

display(

    product_df

    .groupBy("product_category")

    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.20 – Extract unique Product Categories

# COMMAND ----------

category_df = (

    product_df

    .select(

        F.col("product_category")

        .cast("string")

        .alias("category_name")
    )

    .distinct()
)

display(category_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.21 – Generate Category surrogate key

# COMMAND ----------

category_df = category_df.withColumn(

    "category_sk",

    generate_surrogate_key(

        "PRODUCT_CATEGORY",

        ["category_name"]
    )
)

category_df = category_df.select(

    "category_sk",

    "category_name"
)

validate_unique_key(

    category_df,

    "category_sk",

    "Product Category Dimension"
)

display(category_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.22 – Create Product Category Delta Table

# COMMAND ----------

spark.sql(f"""

CREATE TABLE IF NOT EXISTS {dim_category} (

    category_sk STRING NOT NULL,

    category_name STRING,

    created_at TIMESTAMP

)

USING DELTA

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 6 – Agent Branch Dimension implementation
# MAGIC Step 44.23 – Analyse Agent Branch information

# COMMAND ----------

display(

    agent_df

    .groupBy(

        "branch",

        "region"
    )

    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.24 – Extract unique Branch and Region combinations

# COMMAND ----------

branch_df = (

    agent_df

    .select(

        F.col("branch")

        .cast("string")

        .alias("branch_name"),

        F.col("region")

        .cast("string")

        .alias("branch_region")
    )

    .distinct()
)

display(branch_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.25 – Generate Branch surrogate key

# COMMAND ----------

branch_df = branch_df.withColumn(

    "branch_sk",

    generate_surrogate_key(

        "AGENT_BRANCH",

        [
            "branch_name",
            "branch_region"
        ]
    )
)

branch_df = branch_df.select(

    "branch_sk",

    "branch_name",

    "branch_region"
)

validate_unique_key(

    branch_df,

    "branch_sk",

    "Agent Branch Dimension"
)

display(branch_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.26 – Create Agent Branch Delta Table

# COMMAND ----------

spark.sql(f"""

CREATE TABLE IF NOT EXISTS {dim_branch} (

    branch_sk STRING NOT NULL,

    branch_name STRING,

    branch_region STRING,

    created_at TIMESTAMP

)

USING DELTA

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 7 – Incremental loading of normalized dimensions
# MAGIC Step 44.27 – Create reusable lookup MERGE function

# COMMAND ----------

def merge_lookup_dimension(

    source_df,

    target_table,

    key_column
):

    validate_unique_key(

        source_df,

        key_column,

        target_table
    )

    target_df = spark.table(target_table)

    validate_unique_key(

        target_df,

        key_column,

        target_table
    )

    view_name = "lookup_staging_" + uuid.uuid4().hex

    source_df.createOrReplaceTempView(view_name)

    columns = source_df.columns

    insert_columns = ", ".join(

        columns + ["created_at"]
    )

    insert_values = ", ".join(

        [f"s.{c}" for c in columns]

        + ["current_timestamp()"]
    )

    spark.sql(f"""

        MERGE INTO {target_table} t

        USING {view_name} s

        ON t.{key_column} = s.{key_column}

        WHEN NOT MATCHED THEN

        INSERT ({insert_columns})

        VALUES ({insert_values})

    """)

    spark.catalog.dropTempView(view_name)

    print(f"MERGE successful: {target_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.28 – Execute normalized dimension MERGE

# COMMAND ----------

merge_lookup_dimension(

    geography_df,

    dim_geography,

    "geography_sk"
)

merge_lookup_dimension(

    category_df,

    dim_category,

    "category_sk"
)

merge_lookup_dimension(

    branch_df,

    dim_branch,

    "branch_sk"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.29 – Validate published normalized dimensions

# COMMAND ----------

lookup_config = [

    (geography_df, dim_geography, "geography_sk"),

    (category_df, dim_category, "category_sk"),

    (branch_df, dim_branch, "branch_sk")
]

for source_df, table, key in lookup_config:

    target_df = spark.table(table)

    validate_unique_key(target_df, key, table)

    target_batch_df = (

        target_df.join(

            source_df.select(key),

            key,

            "left_semi"
        )

        .select(*source_df.columns)
    )

    assert source_df.exceptAll(

        target_batch_df

    ).count() == 0

    assert target_batch_df.exceptAll(

        source_df

    ).count() == 0

    print(f"Validation successful: {table}")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 8 – Normalize existing Customer Dimension
# MAGIC Step 44.30 – Prepare Geography lookup

# COMMAND ----------

geography_lookup = spark.table(

    dim_geography

).select(

    "geography_sk",

    "region_name"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.31 – Join Customer with Geography Dimension

# COMMAND ----------

customer_geography_df = (

    customer_df.alias("c")

    .join(

        geography_lookup.alias("g"),

        F.col("c.region").eqNullSafe(

            F.col("g.region_name")
        ),

        "left"
    )

    .select(

        "c.*",

        F.col("g.geography_sk")
    )
)

display(customer_geography_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.32 – Validate Customer Geography relationship

# COMMAND ----------

missing_geography_count = (

    customer_geography_df

    .filter(F.col("geography_sk").isNull())

    .count()
)

assert missing_geography_count == 0

assert (

    customer_geography_df.count()

    == customer_df.count()
)

validate_unique_key(

    customer_geography_df,

    "customer_sk",

    "Normalized Customer Dimension"
)

print("Customer Geography relationship validated")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.33 – Remove redundant geographical attribute

# COMMAND ----------

customer_sf_df = (

    customer_geography_df

    .drop("region")
)

display(customer_sf_df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 9 – Normalize existing Product Dimension
# MAGIC Step 44.34 – Prepare Category lookup

# COMMAND ----------

category_lookup = spark.table(

    dim_category

).select(

    "category_sk",

    "category_name"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.35 – Join Product with Category Dimension

# COMMAND ----------

product_category_df = (

    product_df.alias("p")

    .join(

        category_lookup.alias("c"),

        F.col("p.product_category").eqNullSafe(

            F.col("c.category_name")
        ),

        "left"
    )

    .select(

        "p.*",

        F.col("c.category_sk")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.36 – Validate Product Category relationship

# COMMAND ----------

assert (

    product_category_df.count()

    == product_df.count()
)

assert (

    product_category_df

    .filter(F.col("category_sk").isNull())

    .count()

    == 0
)

validate_unique_key(

    product_category_df,

    "product_sk",

    "Normalized Product Dimension"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.37 – Remove redundant Category attribute

# COMMAND ----------

product_sf_df = (

    product_category_df

    .drop("product_category")
)

display(product_sf_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 10 – Normalize existing Agent Dimension
# MAGIC Step 44.38 – Prepare Branch lookup

# COMMAND ----------

branch_lookup = spark.table(

    dim_branch

).select(

    "branch_sk",

    "branch_name",

    "branch_region"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.39 – Join Agent with Branch Dimension

# COMMAND ----------

agent_branch_df = (

    agent_df.alias("a")

    .join(

        branch_lookup.alias("b"),

        (

            F.col("a.branch").eqNullSafe(

                F.col("b.branch_name")
            )

            &

            F.col("a.region").eqNullSafe(

                F.col("b.branch_region")
            )
        ),

        "left"
    )

    .select(

        "a.*",

        F.col("b.branch_sk")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.40 – Validate Agent Branch relationship

# COMMAND ----------

assert (

    agent_branch_df.count()

    == agent_df.count()
)

assert (

    agent_branch_df

    .filter(F.col("branch_sk").isNull())

    .count()

    == 0
)

validate_unique_key(

    agent_branch_df,

    "agent_sk",

    "Normalized Agent Dimension"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.41 – Remove redundant Branch attributes

# COMMAND ----------

agent_sf_df = (

    agent_branch_df

    .drop(

        "branch",

        "region"
    )
)

display(agent_sf_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 11 – Publish Snowflake Dimension Tables
# MAGIC Step 44.42 – Validate SCD Type 2 history preservation

# COMMAND ----------

history_columns_customer = [

    "customer_sk",

    "customer_id",

    "effective_start_date",

    "effective_end_date",

    "is_active"
]

history_columns_agent = [

    "agent_sk",

    "agent_id",

    "effective_start_date",

    "effective_end_date",

    "is_active"
]

# COMMAND ----------

def validate_same_records(source_df, target_df, name):

    target_df = target_df.select(*source_df.columns)

    assert source_df.exceptAll(target_df).count() == 0

    assert target_df.exceptAll(source_df).count() == 0

    print(f"Record reconciliation successful: {name}")

# COMMAND ----------

validate_same_records(

    customer_df.select(*history_columns_customer),

    customer_sf_df.select(*history_columns_customer),

    "Customer SCD Type 2 History"
)

validate_same_records(

    agent_df.select(*history_columns_agent),

    agent_sf_df.select(*history_columns_agent),

    "Agent SCD Type 2 History"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.43 – Publish normalized Dimension Tables

# COMMAND ----------

snowflake_dimensions = [

    (customer_sf_df, dim_customer_sf),

    (product_sf_df, dim_product_sf),

    (agent_sf_df, dim_agent_sf)
]

for df, table in snowflake_dimensions:

    (

        df.write

        .format("delta")

        .mode("overwrite")

        .saveAsTable(table)
    )

    print(f"Snowflake Dimension published: {table}")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.44 – Validate published Dimension Tables

# COMMAND ----------

for df, table in snowflake_dimensions:

    target_df = spark.table(table)

    validate_same_records(

        df,

        target_df,

        table
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 12 – Implement Snowflake Schema analytical joins
# MAGIC Step 44.45 – Understand join relationships

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.46 – Create permanent Snowflake Schema View

# COMMAND ----------

spark.sql(f"""

CREATE OR REPLACE VIEW {snowflake_view} AS

SELECT

    f.*,

    c.customer_id,

    c.customer_name,

    g.region_name AS customer_region,

    c.is_active AS customer_dimension_is_current,

    p.product_id,

    p.product_name,

    pc.category_name AS product_category,

    a.agent_id,

    a.agent_name,

    b.branch_name AS agent_branch,

    b.branch_region AS agent_region,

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

LEFT JOIN {dim_customer_sf} c

    ON f.customer_sk = c.customer_sk

LEFT JOIN {dim_geography} g

    ON c.geography_sk = g.geography_sk

LEFT JOIN {dim_product_sf} p

    ON f.product_sk = p.product_sk

LEFT JOIN {dim_category} pc

    ON p.category_sk = pc.category_sk

LEFT JOIN {dim_agent_sf} a

    ON f.agent_sk = a.agent_sk

LEFT JOIN {dim_branch} b

    ON a.branch_sk = b.branch_sk

LEFT JOIN {dim_date} sd

    ON f.start_date_sk = sd.date_sk

LEFT JOIN {dim_date} md

    ON f.maturity_date_sk = md.date_sk

""")

print("Snowflake Schema View created successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.47 – Read Snowflake Schema View

# COMMAND ----------

snowflake_df = spark.table(snowflake_view)

display(snowflake_df.limit(10))

print(

    "Snowflake Schema count:",

    snowflake_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 13 – Data quality and reconciliation
# MAGIC Step 44.48 – Validate normalized foreign key relationships

# COMMAND ----------

def validate_foreign_key(

    source_df,

    lookup_df,

    source_key,

    lookup_key,

    name
):

    reference_df = lookup_df.select(

        F.col(lookup_key).alias(source_key)
    )

    missing_df = source_df.join(

        reference_df,

        source_key,

        "left_anti"
    )

    missing_count = missing_df.count()

    print(name, "Missing references:", missing_count)

    if missing_count > 0:

        display(missing_df.limit(20))

        raise RuntimeError(

            f"Referential integrity failed: {name}"
        )

    return missing_count

# COMMAND ----------

ri_config = [

    (
        policy_df,
        spark.table(dim_customer_sf),
        "customer_sk",
        "customer_sk",
        "Policy -> Customer"
    ),

    (
        policy_df,
        spark.table(dim_product_sf),
        "product_sk",
        "product_sk",
        "Policy -> Product"
    ),

    (
        policy_df,
        spark.table(dim_agent_sf),
        "agent_sk",
        "agent_sk",
        "Policy -> Agent"
    ),

    (
        customer_sf_df,
        geography_lookup,
        "geography_sk",
        "geography_sk",
        "Customer -> Geography"
    ),

    (
        product_sf_df,
        category_lookup,
        "category_sk",
        "category_sk",
        "Product -> Category"
    ),

    (
        agent_sf_df,
        branch_lookup,
        "branch_sk",
        "branch_sk",
        "Agent -> Branch"
    ),

    (
        policy_df,
        date_df,
        "start_date_sk",
        "date_sk",
        "Policy -> Start Date"
    ),

    (
        policy_df,
        date_df,
        "maturity_date_sk",
        "date_sk",
        "Policy -> Maturity Date"
    )
]

missing_reference_count = 0

for config in ri_config:

    missing_reference_count += validate_foreign_key(

        *config
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.49 – Validate Fact Table grain

# COMMAND ----------

validate_unique_key(

    snowflake_df,

    "policy_id",

    "Snowflake Schema"
)

validate_unique_key(

    snowflake_df,

    "policy_sk",

    "Snowflake Schema"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.50 – Validate record counts

# COMMAND ----------

fact_count = policy_df.count()

star_count = star_df.count()

snowflake_count = snowflake_df.count()

print("Fact count:", fact_count)

print("Star Schema count:", star_count)

print("Snowflake Schema count:", snowflake_count)

assert fact_count > 0

assert fact_count == star_count

assert fact_count == snowflake_count

print("Count reconciliation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.51 – Validate financial totals

# COMMAND ----------

def calculate_financial_totals(df):

    return (

        df.groupBy("currency")

        .agg(

            F.count("*").alias("total_policies"),

            F.sum("monthly_premium")

            .alias("total_monthly_premium"),

            F.sum("annual_premium")

            .alias("total_annual_premium")
        )
    )

# COMMAND ----------

fact_totals_df = calculate_financial_totals(

    policy_df
)

star_totals_df = calculate_financial_totals(

    star_df
)

snowflake_totals_df = calculate_financial_totals(

    snowflake_df
)

validate_same_records(

    fact_totals_df,

    snowflake_totals_df,

    "Fact vs Snowflake financial totals"
)

validate_same_records(

    star_totals_df,

    snowflake_totals_df,

    "Star vs Snowflake financial totals"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.52 – Validate complete Star and Snowflake records

# COMMAND ----------

validate_same_records(

    star_df,

    snowflake_df,

    "Star vs Snowflake Schema"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 14 – Gold Layer business analytics
# MAGIC Step 44.53 – Region-wise Policy performance

# COMMAND ----------

region_kpi_df = (

    snowflake_df

    .groupBy(

        "customer_region",

        "currency"
    )

    .agg(

        F.count("*")

        .alias("total_policies"),

        F.sum(

            F.when(

                F.col("business_policy_status")

                == "ACTIVE",

                1

            ).otherwise(0)

        ).alias("active_policies"),

        F.sum("annual_premium")

        .alias("total_annual_premium")
    )
)

display(region_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.54 – Product Category-wise performance

# COMMAND ----------

category_kpi_df = (

    snowflake_df

    .groupBy(

        "product_category",

        "currency"
    )

    .agg(

        F.count("*")

        .alias("total_policies"),

        F.countDistinct("product_id")

        .alias("unique_products"),

        F.sum("annual_premium")

        .alias("total_annual_premium")
    )
)

display(category_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.55 – Branch-wise Policy performance

# COMMAND ----------

branch_kpi_df = (

    snowflake_df

    .groupBy(

        "agent_branch",

        "agent_region",

        "currency"
    )

    .agg(

        F.count("*")

        .alias("total_policies"),

        F.countDistinct("agent_id")

        .alias("total_agents"),

        F.sum("annual_premium")

        .alias("total_annual_premium")
    )
)

display(branch_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.56 – Validate and publish Gold tables

# COMMAND ----------

gold_outputs = {

    "snowflake_region_kpis": region_kpi_df,

    "snowflake_category_kpis": category_kpi_df,

    "snowflake_branch_kpis": branch_kpi_df
}

expected_totals = policy_df.groupBy("currency").agg(

    F.count("*").alias("total_policies"),

    F.sum("annual_premium")

    .alias("total_annual_premium")
)

for name, df in gold_outputs.items():

    actual_totals = df.groupBy("currency").agg(

        F.sum("total_policies")

        .alias("total_policies"),

        F.sum("total_annual_premium")

        .alias("total_annual_premium")
    )

    validate_same_records(

        expected_totals,

        actual_totals,

        name
    )

# COMMAND ----------

for name, df in gold_outputs.items():

    target_table = f"{catalog}.gold.{name}"

    (

        df.write

        .format("delta")

        .mode("overwrite")

        .saveAsTable(target_table)
    )

    validate_same_records(

        df,

        spark.table(target_table),

        target_table
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 15 – Star versus Snowflake performance comparison
# MAGIC Step 44.57 – Understand the performance difference

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.58 – Prepare identical analytical queries

# COMMAND ----------

def prepare_test_query(view_name):

    return spark.sql(f"""

        SELECT

            customer_region,

            product_category,

            currency,

            COUNT(*) AS total_policies,

            SUM(annual_premium) AS total_premium

        FROM {view_name}

        GROUP BY

            customer_region,

            product_category,

            currency

    """)

# COMMAND ----------

star_query_df = prepare_test_query(star_view)

snowflake_query_df = prepare_test_query(

    snowflake_view
)

validate_same_records(

    star_query_df,

    snowflake_query_df,

    "Performance query result comparison"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.59 – Analyse physical execution plans

# COMMAND ----------

print("STAR SCHEMA EXECUTION PLAN")

star_query_df.explain("formatted")

# COMMAND ----------

print("SNOWFLAKE SCHEMA EXECUTION PLAN")

snowflake_query_df.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.60 – Measure query execution time

# COMMAND ----------

import time
import statistics

# COMMAND ----------

def measure_execution(view_name):

    start = time.perf_counter()

    prepare_test_query(view_name).collect()

    return round(

        time.perf_counter() - start,

        4
    )

# COMMAND ----------

# Warm-up executions

measure_execution(star_view)

measure_execution(snowflake_view)

star_times = []

snowflake_times = []

for i in range(5):

    if i % 2 == 0:

        star_times.append(

            measure_execution(star_view)
        )

        snowflake_times.append(

            measure_execution(snowflake_view)
        )

    else:

        snowflake_times.append(

            measure_execution(snowflake_view)
        )

        star_times.append(

            measure_execution(star_view)
        )

star_median = statistics.median(star_times)

snowflake_median = statistics.median(

    snowflake_times
)

print("Star execution times:", star_times)

print("Snowflake execution times:", snowflake_times)

print("Star median seconds:", star_median)

print("Snowflake median seconds:", snowflake_median)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.62 – Test lookup dimension idempotency

# COMMAND ----------

lookup_tables = [

    dim_geography,

    dim_category,

    dim_branch
]

before_counts = {

    table: spark.table(table).count()

    for table in lookup_tables
}

print(before_counts)

# COMMAND ----------

merge_lookup_dimension(

    geography_df,

    dim_geography,

    "geography_sk"
)

merge_lookup_dimension(

    category_df,

    dim_category,

    "category_sk"
)

merge_lookup_dimension(

    branch_df,

    dim_branch,

    "branch_sk"
)

# COMMAND ----------

for table in lookup_tables:

    after_count = spark.table(table).count()

    assert before_counts[table] == after_count

    print(f"Idempotency successful: {table}")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.63 – Test normalized Dimension snapshot idempotency

# COMMAND ----------

for df, table in snowflake_dimensions:

    version = (

        spark.sql(f"DESCRIBE HISTORY {table}")

        .orderBy(F.desc("version"))

        .select("version")

        .first()[0]
    )

    (

        df.write

        .format("delta")

        .mode("overwrite")

        .saveAsTable(table)
    )

    before_df = (

        spark.read

        .option("versionAsOf", version)

        .table(table)
    )

    after_df = spark.table(table)

    validate_same_records(

        before_df,

        after_df,

        f"Idempotency: {table}"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 17 – Audit logging
# MAGIC Step 44.64 – Create Snowflake Schema audit table

# COMMAND ----------

spark.sql(f"""

CREATE TABLE IF NOT EXISTS {audit_table} (

    run_id STRING,

    model_name STRING,

    fact_count BIGINT,

    star_count BIGINT,

    snowflake_count BIGINT,

    geography_count BIGINT,

    category_count BIGINT,

    branch_count BIGINT,

    missing_reference_count BIGINT,

    star_execution_seconds DOUBLE,

    snowflake_execution_seconds DOUBLE,

    pipeline_execution_seconds DOUBLE,

    processing_status STRING,

    execution_timestamp TIMESTAMP

)

USING DELTA

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 44.65 – Prepare audit records

# COMMAND ----------

execution_seconds = (

    datetime.now(timezone.utc) - start_time

).total_seconds()

audit_records = [

    (

        run_id,

        "POLICY_SNOWFLAKE",

        fact_count,

        star_count,

        snowflake_count,

        spark.table(dim_geography).count(),

        spark.table(dim_category).count(),

        spark.table(dim_branch).count(),

        missing_reference_count,

        float(star_median),

        float(snowflake_median),

        execution_seconds,

        "SUCCESS"
    )
]

# COMMAND ----------

audit_schema = """

    run_id STRING,

    model_name STRING,

    fact_count LONG,

    star_count LONG,

    snowflake_count LONG,

    geography_count LONG,

    category_count LONG,

    branch_count LONG,

    missing_reference_count LONG,

    star_execution_seconds DOUBLE,

    snowflake_execution_seconds DOUBLE,

    pipeline_execution_seconds DOUBLE,

    processing_status STRING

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
# MAGIC Step 44.66 – Publish and verify audit records

# COMMAND ----------

(

    audit_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(audit_table)
)

display(

    spark.table(audit_table)

    .filter(F.col("run_id") == run_id)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 18 – Error handling and recovery
# MAGIC Step 44.67 – Common errors and recovery strategy