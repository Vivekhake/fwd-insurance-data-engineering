# Databricks notebook source
# MAGIC %md
# MAGIC Step 42.5 – Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from datetime import datetime, timezone
import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.6 – Define pipeline configuration

# COMMAND ----------

catalog = "insurance_dev"

campaign_source = f"{catalog}.bronze.campaign_raw"
campaign_customer_source = f"{catalog}.bronze.campaign_customer_raw"
activity_source = f"{catalog}.bronze.telecaller_activity_raw"

campaign_silver = f"{catalog}.silver.campaign_cleaned"
campaign_customer_silver = f"{catalog}.silver.campaign_customer_cleaned"
activity_silver = f"{catalog}.silver.telecaller_activity_cleaned"

dim_campaign = f"{catalog}.mart.dim_campaign"
dim_customer = f"{catalog}.mart.dim_customer"
dim_telecaller = f"{catalog}.mart.dim_telecaller"
dim_date = f"{catalog}.mart.dim_date"

fact_campaign = f"{catalog}.mart.fact_campaign_customer"
fact_activity = f"{catalog}.mart.fact_telecaller_activity"

campaign_quarantine = f"{catalog}.quarantine.campaign_customer_fact_rejected"
activity_quarantine = f"{catalog}.quarantine.telecaller_activity_fact_rejected"

audit_table = f"{catalog}.operations.campaign_telecaller_fact_audit"

run_id = str(uuid.uuid4())
start_time = datetime.now(timezone.utc)

print("Run ID:", run_id)
print("Configuration completed successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.7 – Validate required tables

# COMMAND ----------

required_tables = [
    campaign_source,
    campaign_customer_source,
    activity_source,
    dim_customer,
    dim_telecaller,
    dim_date
]

missing_tables = []

for table in required_tables:

    if spark.catalog.tableExists(table):
        print(f"AVAILABLE: {table}")

    else:
        missing_tables.append(table)
        print(f"MISSING: {table}")

if missing_tables:
    raise RuntimeError(
        f"Required tables unavailable: {missing_tables}"
    )

print("Dependency validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.8 – Read actual Bronze tables

# COMMAND ----------

campaign_raw_df = spark.table(campaign_source)

campaign_customer_raw_df = spark.table(
    campaign_customer_source
)

activity_raw_df = spark.table(activity_source)

print("Campaign:", campaign_raw_df.count())

print(
    "Campaign Customer:",
    campaign_customer_raw_df.count()
)

print("Telecaller Activity:", activity_raw_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.9 – Source schema inspection

# COMMAND ----------

datasets = {
    "Campaign": campaign_raw_df,
    "Campaign Customer": campaign_customer_raw_df,
    "Telecaller Activity": activity_raw_df
}

for name, df in datasets.items():

    print("=" * 60)
    print("Dataset:", name)

    df.printSchema()

    print("Columns:", df.columns)

    display(df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 3 – Reusable utility functions
# MAGIC Step 42.10 – Dynamic column mapping

# COMMAND ----------

def map_columns(df, mapping):

    for target, aliases in mapping.items():

        available = [
            c for c in aliases
            if c in df.columns
        ]

        if len(available) > 1:

            raise RuntimeError(
                f"Ambiguous mapping: {target}: {available}"
            )

        if len(available) == 1:

            df = df.withColumnRenamed(
                available[0],
                target
            )

            print(f"{available[0]} -> {target}")

        else:

            print(f"Unavailable: {target}")

    return df

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.11 – Configure source column mappings

# COMMAND ----------

campaign_mapping = {
    "campaign_id": ["campaign_id"],
    "campaign_name": ["campaign_name", "name"],
    "campaign_status": ["campaign_status", "status"],
    "start_date": ["start_date", "campaign_start_date"],
    "end_date": ["end_date", "campaign_end_date"]
}

campaign_customer_mapping = {
    "campaign_id": ["campaign_id"],
    "customer_id": ["customer_id"],
    "conversion_status": [
        "conversion_status",
        "response_status",
        "status",
        "lead_status"
    ],
    "conversion_date": ["conversion_date"]
}

activity_mapping = {
    "activity_id": ["activity_id", "call_id"],
    "campaign_id": ["campaign_id"],
    "customer_id": ["customer_id"],
    "telecaller_id": ["telecaller_id"],
    "call_duration": [
        "call_duration",
        "duration",
        "duration_seconds"
    ],
    "outcome": ["outcome", "call_outcome"],
    "call_date": ["call_date", "activity_date", "activity_ts"]
}

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.12 – Apply source column mapping

# COMMAND ----------

campaign_df = map_columns(
    campaign_raw_df,
    campaign_mapping
)

campaign_customer_df = map_columns(
    campaign_customer_raw_df,
    campaign_customer_mapping
)

activity_df = map_columns(
    activity_raw_df,
    activity_mapping
)

lead_lookup = campaign_customer_raw_df.select(
    "lead_id",
    "campaign_id",
    "customer_id"
).distinct()

activity_df = activity_df.join(
    lead_lookup,
    "lead_id",
    "left"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.13 – Mandatory column validation

# COMMAND ----------

def validate_columns(df, required_columns):

    missing = [
        c for c in required_columns
        if c not in df.columns
    ]

    if missing:

        raise RuntimeError(
            f"Missing mandatory columns: {missing}"
        )

    print("Mandatory column validation successful")

# COMMAND ----------

validate_columns(
    campaign_df,
    ["campaign_id", "campaign_name"]
)

validate_columns(
    campaign_customer_df,
    [
        "campaign_id",
        "customer_id",
        "conversion_status"
    ]
)

validate_columns(
    activity_df,
    [
        "activity_id",
        "campaign_id",
        "customer_id",
        "telecaller_id",
        "outcome"
    ]
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.14 – Handle optional columns

# COMMAND ----------

def add_optional_columns(df, column_config):

    for column_name, data_type in column_config.items():

        if column_name not in df.columns:

            df = df.withColumn(
                column_name,
                F.lit(None).cast(data_type)
            )

            print(f"Optional column added: {column_name}")

    return df

# COMMAND ----------

campaign_df = add_optional_columns(
    campaign_df,
    {
        "campaign_status": "string",
        "start_date": "date",
        "end_date": "date"
    }
)

campaign_customer_df = add_optional_columns(
    campaign_customer_df,
    {
        "conversion_date": "date"
    }
)

activity_df = add_optional_columns(
    activity_df,
    {
        "call_date": "date",
        "call_duration": "decimal(18,2)"
    }
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.15 – Reusable grain validation function

# COMMAND ----------

def validate_grain(df, keys):

    validate_columns(df, keys)

    invalid_condition = F.lit(False)

    for key in keys:

        invalid_condition = (
            invalid_condition
            | F.col(key).isNull()
            | (F.trim(F.col(key).cast("string")) == "")
        )

    invalid_count = df.filter(
        invalid_condition
    ).count()

    duplicate_count = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print("Business keys:", keys)
    print("Invalid keys:", invalid_count)
    print("Duplicate groups:", duplicate_count)

    if invalid_count > 0 or duplicate_count > 0:

        raise RuntimeError(
            "Business grain validation failed"
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.16 – Reusable latest-record identification

# COMMAND ----------

def get_latest_records(df, keys):

    validate_columns(
        df,
        keys + ["source_updated_at"]
    )

    df = df.distinct()

    invalid_timestamp_count = df.filter(
        F.col("source_updated_at").isNull()
    ).count()

    if invalid_timestamp_count > 0:

        raise RuntimeError(
            "Missing or invalid source timestamps"
        )

    conflicts = (
        df.groupBy(
            *keys,
            "source_updated_at"
        )
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if conflicts > 0:

        raise RuntimeError(
            "Conflicting records with identical timestamps"
        )

    window_spec = (
        Window.partitionBy(*keys)
        .orderBy(
            F.col("source_updated_at").desc()
        )
    )

    latest_df = (
        df.withColumn(
            "rn",
            F.row_number().over(window_spec)
        )
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    validate_grain(latest_df, keys)

    return latest_df

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.17 – Source timestamp management

# COMMAND ----------

def add_source_timestamp(df):

    if "updated_at" in df.columns:

        df = df.withColumn(
            "source_updated_at",
            F.expr("try_cast(updated_at AS TIMESTAMP)")
        )

    elif "_ingestion_timestamp" in df.columns:

        df = df.withColumn(
            "source_updated_at",
            F.col("_ingestion_timestamp").cast("timestamp")
        )

        print("WARNING: Using ingestion timestamp")

    else:

        raise RuntimeError(
            "No reliable record ordering timestamp available"
        )

    return df

# COMMAND ----------

campaign_df = add_source_timestamp(campaign_df)

campaign_customer_df = add_source_timestamp(
    campaign_customer_df
)

activity_df = add_source_timestamp(activity_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 4 – Campaign Dimension implementation
# MAGIC Step 42.18 – Clean and standardize Campaign data

# COMMAND ----------

campaign_cleaned_df = campaign_df.select(

    F.trim(
        F.col("campaign_id").cast("string")
    ).alias("campaign_id"),

    F.trim(
        F.col("campaign_name")
    ).alias("campaign_name"),

    F.upper(
        F.trim(F.col("campaign_status"))
    ).alias("campaign_status"),

    F.expr(
        "try_cast(start_date AS DATE)"
    ).alias("start_date"),

    F.expr(
        "try_cast(end_date AS DATE)"
    ).alias("end_date"),

    "source_updated_at"
)

display(campaign_cleaned_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.19 – Validate Campaign data

# COMMAND ----------

invalid_campaign_df = campaign_cleaned_df.filter(

    F.col("campaign_id").isNull()

    | (F.col("campaign_id") == "")

    | F.col("campaign_name").isNull()

    | (F.col("campaign_name") == "")

    | (
        F.col("start_date").isNotNull()
        & F.col("end_date").isNotNull()
        & (F.col("end_date") < F.col("start_date"))
    )
)

invalid_count = invalid_campaign_df.count()

if invalid_count > 0:

    display(invalid_campaign_df)

    raise RuntimeError(
        f"Invalid Campaign records: {invalid_count}"
    )

print("Campaign validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.20 – Deduplicate Campaign records

# COMMAND ----------

campaign_cleaned_df = get_latest_records(
    campaign_cleaned_df,
    ["campaign_id"]
)

display(campaign_cleaned_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.21 – Publish Campaign Silver table

# COMMAND ----------

(
    campaign_cleaned_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(campaign_silver)
)

print("Campaign Silver table created")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.22 – Generate Campaign surrogate key

# COMMAND ----------

campaign_dim_df = campaign_cleaned_df.withColumn(

    "campaign_sk",

    F.sha2(
        F.concat(
            F.lit("CAMPAIGN|"),
            F.col("campaign_id")
        ),
        256
    )
)

display(
    campaign_dim_df.select(
        "campaign_id",
        "campaign_sk"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.23 – Create reusable record hash function

# COMMAND ----------

def generate_record_hash(df, exclude_columns):

    hash_columns = sorted([
        c for c in df.columns
        if c not in exclude_columns
    ])

    return df.withColumn(

        "record_hash",

        F.sha2(
            F.to_json(
                F.struct(
                    *[F.col(c) for c in hash_columns]
                ),
                {"ignoreNullFields": "false"}
            ),
            256
        )
    )

# COMMAND ----------

campaign_dim_df = generate_record_hash(

    campaign_dim_df,

    [
        "campaign_sk",
        "campaign_id",
        "source_updated_at"
    ]
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.24 – Create reusable Delta MERGE function

# COMMAND ----------

def merge_dataset(
    source_df,
    target_table,
    keys,
    surrogate_key
):

    validate_grain(source_df, keys)
    validate_grain(source_df, [surrogate_key])

    if not spark.catalog.tableExists(target_table):

        (
            source_df
            .withColumn(
                "created_at",
                F.current_timestamp()
            )
            .withColumn(
                "updated_at",
                F.current_timestamp()
            )
            .write
            .format("delta")
            .mode("append")
            .saveAsTable(target_table)
        )

        print(f"Initial load: {target_table}")
        return

    target_df = spark.table(target_table)

    validate_grain(target_df, keys)
    validate_grain(target_df, [surrogate_key])

    missing = set(source_df.columns) - set(
        target_df.columns
    )

    if missing:

        raise RuntimeError(
            f"Missing target columns: {missing}"
        )

    matched_df = (
        source_df.alias("s")
        .join(
            target_df.alias("t"),
            keys,
            "inner"
        )
    )

    stale_count = matched_df.filter(
        F.col("s.source_updated_at")
        < F.col("t.source_updated_at")
    ).count()

    if stale_count > 0:

        raise RuntimeError(
            f"Stale source records: {stale_count}"
        )

    conflict_count = matched_df.filter(

        (
            F.col("s.source_updated_at")
            == F.col("t.source_updated_at")
        )

        & ~F.col("s.record_hash").eqNullSafe(
            F.col("t.record_hash")
        )

    ).count()

    if conflict_count > 0:

        raise RuntimeError(
            f"Equal timestamp conflicts: {conflict_count}"
        )

    condition = " AND ".join(
        [f"t.{key} = s.{key}" for key in keys]
    )

    update_mapping = {
        c: f"s.{c}"
        for c in source_df.columns
        if c not in keys + [surrogate_key]
    }

    update_mapping["updated_at"] = "current_timestamp()"

    insert_mapping = {
        c: f"s.{c}"
        for c in source_df.columns
    }

    insert_mapping["created_at"] = "current_timestamp()"
    insert_mapping["updated_at"] = "current_timestamp()"

    (
        DeltaTable.forName(spark, target_table)
        .alias("t")
        .merge(
            source_df.alias("s"),
            condition
        )
        .whenMatchedUpdate(

            condition="""
                s.source_updated_at > t.source_updated_at
            """,

            set=update_mapping
        )
        .whenNotMatchedInsert(
            values=insert_mapping
        )
        .execute()
    )

    print(f"MERGE completed: {target_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.25 – Load Campaign Dimension

# COMMAND ----------

merge_dataset(
    campaign_dim_df,
    dim_campaign,
    ["campaign_id"],
    "campaign_sk"
)

display(spark.table(dim_campaign))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.26 – Validate Campaign Dimension

# COMMAND ----------

campaign_dimension_df = spark.table(
    dim_campaign
)

validate_grain(
    campaign_dimension_df,
    ["campaign_id"]
)

validate_grain(
    campaign_dimension_df,
    ["campaign_sk"]
)

print(
    "Campaign Dimension count:",
    campaign_dimension_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 5 – Campaign Customer Silver processing
# MAGIC Step 42.27 – Clean Campaign Customer records

# COMMAND ----------

campaign_customer_cleaned_df = (
    campaign_customer_df.select(

        F.trim(
            F.col("campaign_id").cast("string")
        ).alias("campaign_id"),

        F.trim(
            F.col("customer_id").cast("string")
        ).alias("customer_id"),

        F.upper(
            F.trim(F.col("conversion_status"))
        ).alias("conversion_status"),

        F.expr(
            "try_cast(conversion_date AS DATE)"
        ).alias("conversion_date"),

        "source_updated_at"
    )
)

display(campaign_customer_cleaned_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.28 – Understand actual conversion statuses

# COMMAND ----------

display(
    campaign_customer_cleaned_df
    .groupBy("conversion_status")
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.29 – Apply Campaign Customer data quality rules

# COMMAND ----------

allowed_statuses = [
    "CONVERTED",
    "NOT_CONVERTED",
    "PENDING",
    "OPEN",
    "UNKNOWN"
]

campaign_customer_cleaned_df = (
    campaign_customer_cleaned_df
    .withColumn(

        "conversion_status",

        F.when(
            F.col("conversion_status").isNull()
            | (F.col("conversion_status") == ""),
            "UNKNOWN"
        )
        .otherwise(F.col("conversion_status"))
    )
)

campaign_customer_dq_df = (
    campaign_customer_cleaned_df
    .withColumn(

        "_dq_errors",

        F.filter(

            F.array(

                F.when(
                    F.col("campaign_id").isNull()
                    | (F.col("campaign_id") == ""),
                    "INVALID_CAMPAIGN_ID"
                ),

                F.when(
                    F.col("customer_id").isNull()
                    | (F.col("customer_id") == ""),
                    "INVALID_CUSTOMER_ID"
                ),

                F.when(
                    ~F.col("conversion_status")
                    .isin(allowed_statuses),
                    "INVALID_CONVERSION_STATUS"
                ),

                F.when(
                    F.col("source_updated_at").isNull(),
                    "INVALID_SOURCE_TIMESTAMP"
                )
            ),

            lambda x: x.isNotNull()
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.30 – Separate valid and rejected records

# COMMAND ----------

campaign_valid_df = campaign_customer_dq_df.filter(
    F.size("_dq_errors") == 0
)

campaign_rejected_df = campaign_customer_dq_df.filter(
    F.size("_dq_errors") > 0
)

assert (
    campaign_customer_dq_df.count()
    ==
    campaign_valid_df.count()
    + campaign_rejected_df.count()
)

print("Valid records:", campaign_valid_df.count())

print(
    "Rejected records:",
    campaign_rejected_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.31 – Campaign Customer deduplication

# COMMAND ----------

campaign_latest_df = get_latest_records(

    campaign_valid_df.drop("_dq_errors"),

    ["campaign_id", "customer_id"]
)

print(
    "Before deduplication:",
    campaign_valid_df.count()
)

print(
    "After deduplication:",
    campaign_latest_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.32 – Publish Campaign Customer Silver table

# COMMAND ----------

if campaign_rejected_df.count() == 0:

    (
        campaign_latest_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(campaign_customer_silver)
    )

    print("Campaign Customer Silver created")

else:

    print("Silver publication pending DQ review")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 6 – Telecaller Activity Silver processing
# MAGIC Step 42.33 – Validate call duration units

# COMMAND ----------

display(
    activity_df.select("call_duration")
    .summary()
)

display(
    activity_df.groupBy("outcome").count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC For our sample business scenario, the duration is in seconds.

# COMMAND ----------

duration_unit = "seconds"

if duration_unit not in ["seconds", "minutes"]:

    raise RuntimeError(
        "Call duration unit not confirmed"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.34 – Clean Telecaller Activity records

# COMMAND ----------

activity_cleaned_df = activity_df.select(

    F.trim(
        F.col("activity_id").cast("string")
    ).alias("activity_id"),

    F.trim(
        F.col("campaign_id").cast("string")
    ).alias("campaign_id"),

    F.trim(
        F.col("customer_id").cast("string")
    ).alias("customer_id"),

    F.trim(
        F.col("telecaller_id").cast("string")
    ).alias("telecaller_id"),

    F.expr(
        "try_cast(call_duration AS DECIMAL(18,2))"
    ).alias("call_duration"),

    F.upper(
        F.trim(F.col("outcome"))
    ).alias("outcome"),

    F.expr(
        "try_cast(call_date AS DATE)"
    ).alias("call_date"),

    "source_updated_at"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.35 – Standardize call duration

# COMMAND ----------

multiplier = 60 if duration_unit == "minutes" else 1

activity_cleaned_df = (
    activity_cleaned_df
    .withColumn(

        "call_duration_seconds",

        (
            F.col("call_duration") * multiplier
        ).cast("decimal(20,2)")
    )
    .drop("call_duration")
)

display(activity_cleaned_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.36 – Apply Telecaller Activity DQ rules

# COMMAND ----------

allowed_outcomes = [
    "INTERESTED",
    "NOT_INTERESTED",
    "FOLLOW_UP",
    "CONVERTED",
    "NO_ANSWER",
    "BUSY",
    "CONTACTED",
    "UNKNOWN"
]

activity_cleaned_df = (
    activity_cleaned_df.withColumn(

        "outcome",

        F.when(
            F.col("outcome").isNull()
            | (F.col("outcome") == ""),
            "UNKNOWN"
        )
        .otherwise(F.col("outcome"))
    )
)

activity_dq_df = activity_cleaned_df.withColumn(

    "_dq_errors",

    F.filter(

        F.array(

            F.when(
                F.col("activity_id").isNull()
                | (F.col("activity_id") == ""),
                "INVALID_ACTIVITY_ID"
            ),

            F.when(
                F.col("campaign_id").isNull()
                | (F.col("campaign_id") == ""),
                "INVALID_CAMPAIGN_ID"
            ),

            F.when(
                F.col("customer_id").isNull()
                | (F.col("customer_id") == ""),
                "INVALID_CUSTOMER_ID"
            ),

            F.when(
                F.col("telecaller_id").isNull()
                | (F.col("telecaller_id") == ""),
                "INVALID_TELECALLER_ID"
            ),

            F.when(
                F.col("call_duration_seconds") < 0,
                "INVALID_CALL_DURATION"
            ),

            F.when(
                ~F.col("outcome").isin(allowed_outcomes),
                "INVALID_CALL_OUTCOME"
            ),

            F.when(
                F.col("source_updated_at").isNull(),
                "INVALID_SOURCE_TIMESTAMP"
            )
        ),

        lambda x: x.isNotNull()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.37 – Separate valid and rejected activities

# COMMAND ----------

activity_valid_df = activity_dq_df.filter(
    F.size("_dq_errors") == 0
)

activity_rejected_df = activity_dq_df.filter(
    F.size("_dq_errors") > 0
)

assert (
    activity_dq_df.count()
    ==
    activity_valid_df.count()
    + activity_rejected_df.count()
)

print("Valid activities:", activity_valid_df.count())

print(
    "Rejected activities:",
    activity_rejected_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.38 – Deduplicate Telecaller Activity

# COMMAND ----------

activity_latest_df = get_latest_records(

    activity_valid_df.drop("_dq_errors"),

    ["activity_id"]
)

display(activity_latest_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.39 – Publish Telecaller Activity Silver

# COMMAND ----------

if activity_rejected_df.count() == 0:

    (
        activity_latest_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(activity_silver)
    )

    print("Telecaller Activity Silver created")

else:

    print("Silver publication pending DQ review")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 7 – Dimension lookups and referential integrity
# MAGIC Step 42.40 – Read Dimension Tables

# COMMAND ----------

customer_dim_df = spark.table(dim_customer)

campaign_dim_df = spark.table(dim_campaign)

telecaller_dim_df = spark.table(dim_telecaller)

date_dim_df = spark.table(dim_date)

print("All required dimensions loaded")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.41 – Prepare Customer Dimension lookup

# COMMAND ----------

current_customer_lookup = (
    customer_dim_df
    .filter(F.col("is_active") == True)
    .select(

        F.trim(
            F.col("customer_id").cast("string")
        ).alias("customer_id"),

        "customer_sk"
    )
)

validate_grain(
    current_customer_lookup,
    ["customer_id"]
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.42 – Prepare Campaign and Telecaller lookups

# COMMAND ----------

campaign_lookup = campaign_dim_df.select(
    "campaign_id",
    "campaign_sk"
)

telecaller_lookup = telecaller_dim_df.select(

    F.trim(
        F.col("telecaller_id").cast("string")
    ).alias("telecaller_id"),

    "telecaller_sk"
)

validate_grain(
    campaign_lookup,
    ["campaign_id"]
)

validate_grain(
    telecaller_lookup,
    ["telecaller_id"]
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.43 – Campaign Customer dimension enrichment

# COMMAND ----------

campaign_enriched_df = (

    campaign_latest_df

    .join(
        F.broadcast(campaign_lookup),
        "campaign_id",
        "left"
    )

    .join(
        current_customer_lookup,
        "customer_id",
        "left"
    )

    .withColumn(

        "customer_sk_lookup_method",

        F.when(
            F.col("customer_sk").isNotNull(),
            "CURRENT_STATE"
        )
        .otherwise("NOT_FOUND")
    )
)

assert (
    campaign_enriched_df.count()
    ==
    campaign_latest_df.count()
)

display(campaign_enriched_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.44 – Telecaller Activity historical Customer lookup

# COMMAND ----------

def lookup_activity_customer(
    fact_df,
    dimension_df
):

    f = fact_df.alias("f")

    d = dimension_df.alias("d")

    condition = (

        (
            F.col("f.customer_id")
            ==
            F.trim(
                F.col("d.customer_id").cast("string")
            )
        )

        & (
            F.col("f.call_date").cast("timestamp")
            >= F.col("d.effective_start_date")
        )

        & (
            F.col("d.effective_end_date").isNull()

            | (
                F.col("f.call_date").cast("timestamp")
                < F.col("d.effective_end_date")
            )
        )
    )

    result_df = (

        f.join(d, condition, "left")

        .select(
            "f.*",
            F.col("d.customer_sk")
            .alias("historical_customer_sk")
        )
    )

    assert result_df.count() == fact_df.count()

    current_lookup = current_customer_lookup.select(

        "customer_id",

        F.col("customer_sk")
        .alias("current_customer_sk")
    )

    result_df = result_df.join(
        current_lookup,
        "customer_id",
        "left"
    )

    result_df = result_df.withColumn(

        "customer_sk_lookup_method",

        F.when(
            F.col("historical_customer_sk").isNotNull(),
            "HISTORICAL"
        )

        .when(
            F.col("current_customer_sk").isNotNull()
            & F.col("call_date").isNull(),
            "CURRENT_NO_EVENT_DATE"
        )

        .when(
            F.col("current_customer_sk").isNotNull(),
            "CURRENT_FALLBACK"
        )

        .otherwise("NOT_FOUND")
    )

    return (

        result_df.withColumn(

            "customer_sk",

            F.coalesce(
                "historical_customer_sk",
                "current_customer_sk"
            )
        )

        .drop(
            "historical_customer_sk",
            "current_customer_sk"
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.45 – Enrich Telecaller Activity

# COMMAND ----------

activity_enriched_df = (

    activity_latest_df

    .join(
        F.broadcast(campaign_lookup),
        "campaign_id",
        "left"
    )

    .join(
        F.broadcast(telecaller_lookup),
        "telecaller_id",
        "left"
    )
)

activity_enriched_df = lookup_activity_customer(
    activity_enriched_df,
    customer_dim_df
)

assert (
    activity_enriched_df.count()
    ==
    activity_latest_df.count()
)

display(
    activity_enriched_df
    .groupBy("customer_sk_lookup_method")
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.46 – Date Dimension lookup

# COMMAND ----------

date_lookup = date_dim_df.select(
    "full_date",
    "date_sk"
)

validate_grain(
    date_lookup,
    ["full_date"]
)

campaign_enriched_df = campaign_enriched_df.join(

    F.broadcast(
        date_lookup.select(

            F.col("full_date")
            .alias("conversion_date"),

            F.col("date_sk")
            .alias("conversion_date_sk")
        )
    ),

    "conversion_date",
    "left"
)

activity_enriched_df = activity_enriched_df.join(

    F.broadcast(
        date_lookup.select(

            F.col("full_date")
            .alias("call_date"),

            F.col("date_sk")
            .alias("call_date_sk")
        )
    ),

    "call_date",
    "left"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.47 – Validate dimension references

# COMMAND ----------

def validate_dimension_references(
    df,
    required_keys,
    date_pairs
):

    rules = [

        F.when(
            F.col(key).isNull(),
            f"{key.upper()}_NOT_FOUND"
        )

        for key in required_keys
    ]

    for date_column, sk_column in date_pairs:

        rules.append(

            F.when(

                F.col(date_column).isNotNull()

                & F.col(sk_column).isNull(),

                f"{sk_column.upper()}_NOT_FOUND"
            )
        )

    checked_df = df.withColumn(

        "_dq_errors",

        F.filter(
            F.array(*rules),
            lambda x: x.isNotNull()
        )
    )

    return (

        checked_df.filter(
            F.size("_dq_errors") == 0
        ),

        checked_df.filter(
            F.size("_dq_errors") > 0
        )
    )

# COMMAND ----------

campaign_fact_valid_df, campaign_ri_rejected_df = (
    validate_dimension_references(

        campaign_enriched_df,

        ["campaign_sk", "customer_sk"],

        [
            ("conversion_date", "conversion_date_sk")
        ]
    )
)

activity_fact_valid_df, activity_ri_rejected_df = (
    validate_dimension_references(

        activity_enriched_df,

        [
            "campaign_sk",
            "customer_sk",
            "telecaller_sk"
        ],

        [
            ("call_date", "call_date_sk")
        ]
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.48 – Quarantine management

# COMMAND ----------

campaign_all_rejected_df = (
    campaign_rejected_df.unionByName(
        campaign_ri_rejected_df,
        allowMissingColumns=True
    )
)

activity_all_rejected_df = (
    activity_rejected_df.unionByName(
        activity_ri_rejected_df,
        allowMissingColumns=True
    )
)

# COMMAND ----------

def publish_quarantine(df, target_table):

    result_df = (

        df.withColumn(
            "_run_id",
            F.lit(run_id)
        )

        .withColumn(
            "_quarantine_status",
            F.lit("PENDING")
        )

        .withColumn(
            "_quarantine_timestamp",
            F.current_timestamp()
        )
    )

    (
        result_df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(target_table)
    )

# COMMAND ----------

publish_quarantine(
    campaign_all_rejected_df,
    campaign_quarantine
)

publish_quarantine(
    activity_all_rejected_df,
    activity_quarantine
)

print(
    "Campaign rejected:",
    campaign_all_rejected_df.count()
)

print(
    "Activity rejected:",
    activity_all_rejected_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 8 – Fact Table business transformations
# MAGIC Step 42.49 – Campaign conversion indicators

# COMMAND ----------

campaign_fact_valid_df = (

    campaign_fact_valid_df

    .withColumn(
        "is_targeted",
        F.lit(1)
    )

    .withColumn(
        "is_converted",

        F.when(
            F.col("conversion_status") == "CONVERTED",
            1
        ).otherwise(0)
    )

    .withColumn(
        "is_not_converted",

        F.when(
            F.col("conversion_status") == "NOT_CONVERTED",
            1
        ).otherwise(0)
    )

    .withColumn(
        "is_pending",

        F.when(
            F.col("conversion_status") == "PENDING",
            1
        ).otherwise(0)
    )

    .withColumn(
        "is_unknown",

        F.when(
            F.col("conversion_status") == "UNKNOWN",
            1
        ).otherwise(0)
    )

    .withColumn(
        "is_open",

        F.when(
            F.col("conversion_status") == "OPEN",
            1
        ).otherwise(0)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.50 – Telecaller Activity indicators

# COMMAND ----------

activity_fact_valid_df = (

    activity_fact_valid_df

    .withColumn(
        "call_count",
        F.lit(1)
    )

    .withColumn(
        "is_interested",

        F.when(
            F.col("outcome") == "INTERESTED",
            1
        ).otherwise(0)
    )

    .withColumn(
        "is_not_interested",

        F.when(
            F.col("outcome") == "NOT_INTERESTED",
            1
        ).otherwise(0)
    )

    .withColumn(
        "is_follow_up",

        F.when(
            F.col("outcome") == "FOLLOW_UP",
            1
        ).otherwise(0)
    )

    .withColumn(
        "is_converted_call",

        F.when(
            F.col("outcome") == "CONVERTED",
            1
        ).otherwise(0)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.51 – Generate Fact surrogate keys

# COMMAND ----------

campaign_fact_valid_df = (
    campaign_fact_valid_df.withColumn(

        "campaign_customer_sk",

        F.sha2(
            F.to_json(
                F.struct(
                    "campaign_id",
                    "customer_id"
                )
            ),
            256
        )
    )
)

activity_fact_valid_df = (
    activity_fact_valid_df.withColumn(

        "activity_sk",

        F.sha2(
            F.concat(
                F.lit("ACTIVITY|"),
                F.col("activity_id")
            ),
            256
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.52 – Prepare final Campaign Customer Fact

# COMMAND ----------

fact_campaign_df = campaign_fact_valid_df.select(

    "campaign_customer_sk",

    "campaign_id",
    "customer_id",

    "campaign_sk",
    "customer_sk",

    "conversion_date_sk",
    "conversion_status",

    "is_targeted",
    "is_converted",
    "is_not_converted",
    "is_pending",
    "is_unknown",
    "is_open",

    "customer_sk_lookup_method",

    "source_updated_at"
)

fact_campaign_df = generate_record_hash(

    fact_campaign_df,

    [
        "campaign_customer_sk",
        "source_updated_at"
    ]
)

display(fact_campaign_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.53 – Prepare final Telecaller Activity Fact

# COMMAND ----------

fact_activity_df = activity_fact_valid_df.select(

    "activity_sk",
    "activity_id",

    "campaign_id",
    "customer_id",
    "telecaller_id",

    "campaign_sk",
    "customer_sk",
    "telecaller_sk",

    "call_date_sk",

    "call_duration_seconds",
    "outcome",

    "call_count",
    "is_interested",
    "is_not_interested",
    "is_follow_up",
    "is_converted_call",

    "customer_sk_lookup_method",

    "source_updated_at"
)

fact_activity_df = generate_record_hash(

    fact_activity_df,

    [
        "activity_sk",
        "source_updated_at"
    ]
)

display(fact_activity_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 9 – Fact Table creation and incremental MERGE
# MAGIC Step 42.54 – Validate Fact Table grain

# COMMAND ----------

validate_grain(
    fact_campaign_df,
    ["campaign_id", "customer_id"]
)

validate_grain(
    fact_campaign_df,
    ["campaign_customer_sk"]
)

validate_grain(
    fact_activity_df,
    ["activity_id"]
)

validate_grain(
    fact_activity_df,
    ["activity_sk"]
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.55 – Source count reconciliation

# COMMAND ----------

campaign_source_count = campaign_customer_raw_df.count()

campaign_valid_count = fact_campaign_df.count()

campaign_rejected_count = campaign_all_rejected_df.count()

campaign_duplicate_count = (
    campaign_valid_df.count()
    - campaign_latest_df.count()
)

assert campaign_source_count == (

    campaign_valid_count

    + campaign_rejected_count

    + campaign_duplicate_count
)

# COMMAND ----------

activity_source_count = activity_raw_df.count()

activity_valid_count = fact_activity_df.count()

activity_rejected_count = activity_all_rejected_df.count()

activity_duplicate_count = (
    activity_valid_df.count()
    - activity_latest_df.count()
)

assert activity_source_count == (

    activity_valid_count

    + activity_rejected_count

    + activity_duplicate_count
)

print("Source count reconciliation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.56 – Business indicator validation

# COMMAND ----------

invalid_indicator_count = (

    fact_campaign_df.filter(

        (
            F.col("is_converted")
            + F.col("is_not_converted")
            + F.col("is_pending")
            + F.col("is_unknown")
            + F.col("is_open")
        )

        != F.col("is_targeted")
    )

    .count()
)

if invalid_indicator_count > 0:

    raise RuntimeError(
        "Campaign indicator validation failed"
    )

print("Business indicator validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.57 – Publication safety check

# COMMAND ----------

if campaign_rejected_count > 0:

    raise RuntimeError(
        "Campaign publication blocked: review quarantine"
    )

if activity_rejected_count > 0:

    raise RuntimeError(
        "Activity publication blocked: review quarantine"
    )

if campaign_source_count > 0 and campaign_valid_count == 0:

    raise RuntimeError(
        "All Campaign Customer records rejected"
    )

if activity_source_count > 0 and activity_valid_count == 0:

    raise RuntimeError(
        "All Telecaller Activity records rejected"
    )

print("Fact publication approved")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.58 – Load Campaign Customer Fact Table

# COMMAND ----------

merge_dataset(

    fact_campaign_df,

    fact_campaign,

    ["campaign_id", "customer_id"],

    "campaign_customer_sk"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.59 – Load Telecaller Activity Fact Table

# COMMAND ----------

merge_dataset(

    fact_activity_df,

    fact_activity,

    ["activity_id"],

    "activity_sk"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.60 – Validate published Fact Tables

# COMMAND ----------

campaign_target_df = spark.table(
    fact_campaign
)

activity_target_df = spark.table(
    fact_activity
)

validate_grain(
    campaign_target_df,
    ["campaign_id", "customer_id"]
)

validate_grain(
    activity_target_df,
    ["activity_id"]
)

print(
    "Campaign Fact count:",
    campaign_target_df.count()
)

print(
    "Activity Fact count:",
    activity_target_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.61 – Source-to-target record reconciliation

# COMMAND ----------

def validate_published_records(
    source_df,
    target_table,
    keys
):

    target_batch_df = (

        spark.table(target_table)

        .join(
            source_df.select(*keys),
            keys,
            "left_semi"
        )

        .select(*source_df.columns)
    )

    missing_records = source_df.exceptAll(
        target_batch_df
    ).count()

    unexpected_records = target_batch_df.exceptAll(
        source_df
    ).count()

    if missing_records > 0 or unexpected_records > 0:

        raise RuntimeError(
            "Source-target reconciliation failed"
        )

    print(f"Reconciliation successful: {target_table}")

# COMMAND ----------

validate_published_records(
    fact_campaign_df,
    fact_campaign,
    ["campaign_id", "customer_id"]
)

validate_published_records(
    fact_activity_df,
    fact_activity,
    ["activity_id"]
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 10 – Gold business KPI implementation
# MAGIC Step 42.62 – Campaign conversion KPIs

# COMMAND ----------

campaign_kpi_df = (

    campaign_target_df

    .groupBy("campaign_id")

    .agg(

        F.sum("is_targeted")
        .alias("targeted_customers"),

        F.sum("is_converted")
        .alias("converted_customers"),

        F.sum("is_not_converted")
        .alias("not_converted_customers"),

        F.sum("is_pending")
        .alias("pending_customers"),

        F.sum("is_unknown")
        .alias("unknown_status_customers")
    )

    .withColumn(

        "conversion_rate",

        F.when(

            F.col("targeted_customers") > 0,

            F.round(

                F.col("converted_customers")
                * 100.0
                / F.col("targeted_customers"),

                2
            )
        )
    )
)

display(campaign_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.63 – Telecaller performance KPIs

# COMMAND ----------

telecaller_kpi_df = (

    activity_target_df

    .groupBy("telecaller_id")

    .agg(

        F.sum("call_count")
        .alias("total_calls"),

        F.countDistinct("customer_id")
        .alias("unique_customers_called"),

        F.sum("call_duration_seconds")
        .alias("total_call_duration"),

        F.round(
            F.avg("call_duration_seconds"),
            2
        ).alias("average_call_duration"),

        F.sum("is_follow_up")
        .alias("follow_up_calls"),

        F.sum("is_interested")
        .alias("interested_calls"),

        F.sum("is_converted_call")
        .alias("converted_calls")
    )
)

display(telecaller_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.64 – Campaign-wise call performance

# COMMAND ----------

campaign_call_kpi_df = (

    activity_target_df

    .groupBy("campaign_id")

    .agg(

        F.sum("call_count")
        .alias("total_calls"),

        F.countDistinct("customer_id")
        .alias("unique_customers_called"),

        F.sum("is_follow_up")
        .alias("follow_up_calls"),

        F.round(
            F.avg("call_duration_seconds"),
            2
        ).alias("average_call_duration")
    )
)

display(campaign_call_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.65 – Combine both Fact Table KPIs

# COMMAND ----------

final_campaign_kpi_df = (

    campaign_kpi_df

    .join(
        campaign_call_kpi_df,
        "campaign_id",
        "left"
    )

    .join(
        campaign_dim_df.select(
            "campaign_id",
            "campaign_name"
        ),
        "campaign_id",
        "left"
    )

    .fillna({

        "total_calls": 0,

        "unique_customers_called": 0,

        "follow_up_calls": 0
    })
)

display(final_campaign_kpi_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.66 – Publish Gold analytics tables

# COMMAND ----------

gold_outputs = {

    "campaign_conversion_kpis":
        final_campaign_kpi_df,

    "telecaller_performance_kpis":
        telecaller_kpi_df,

    "campaign_call_kpis":
        campaign_call_kpi_df
}

for table_name, df in gold_outputs.items():

    target = f"{catalog}.gold.{table_name}"

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target)
    )

    print(f"Gold table published: {target}")

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 11 – Audit and monitoring
# MAGIC Step 42.67 – Create audit table

# COMMAND ----------

spark.sql(f"""

CREATE TABLE IF NOT EXISTS {audit_table} (

    run_id STRING,

    dataset_name STRING,

    source_count BIGINT,

    valid_count BIGINT,

    rejected_count BIGINT,

    duplicate_count BIGINT,

    target_count BIGINT,

    processing_status STRING,

    execution_timestamp TIMESTAMP

)

USING DELTA

""")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.68 – Insert pipeline audit records

# COMMAND ----------

audit_records = [

    (
        run_id,
        "campaign_customer",
        campaign_source_count,
        campaign_valid_count,
        campaign_rejected_count,
        campaign_duplicate_count,
        campaign_target_df.count(),
        "SUCCESS"
    ),

    (
        run_id,
        "telecaller_activity",
        activity_source_count,
        activity_valid_count,
        activity_rejected_count,
        activity_duplicate_count,
        activity_target_df.count(),
        "SUCCESS"
    )
]

audit_schema = """

    run_id STRING,

    dataset_name STRING,

    source_count BIGINT,

    valid_count BIGINT,

    rejected_count BIGINT,

    duplicate_count BIGINT,

    target_count BIGINT,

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

(
    audit_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(audit_table)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 42.69 – Verify audit output

# COMMAND ----------

display(

    spark.table(audit_table)

    .filter(
        F.col("run_id") == run_id
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Phase 12 – Idempotency and incremental testing
# MAGIC Step 42.70 – Test idempotency

# COMMAND ----------

campaign_before_df = spark.table(
    fact_campaign
)

activity_before_df = spark.table(
    fact_activity
)

campaign_before_version = (
    DeltaTable.forName(spark, fact_campaign)
    .history(1)
    .select("version")
    .first()[0]
)

activity_before_version = (
    DeltaTable.forName(spark, fact_activity)
    .history(1)
    .select("version")
    .first()[0]
)

# COMMAND ----------

# MAGIC %md
# MAGIC Execute the MERGE functions again.

# COMMAND ----------

merge_dataset(
    fact_campaign_df,
    fact_campaign,
    ["campaign_id", "customer_id"],
    "campaign_customer_sk"
)

merge_dataset(
    fact_activity_df,
    fact_activity,
    ["activity_id"],
    "activity_sk"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate the previous Delta snapshots against the current tables.

# COMMAND ----------

for table, version in [

    (fact_campaign, campaign_before_version),

    (fact_activity, activity_before_version)

]:

    before_df = (

        spark.read

        .option("versionAsOf", version)

        .table(table)
    )

    after_df = spark.table(table)

    assert before_df.count() == after_df.count()

    assert before_df.exceptAll(after_df).count() == 0

    assert after_df.exceptAll(before_df).count() == 0

    print(f"Idempotency successful: {table}")