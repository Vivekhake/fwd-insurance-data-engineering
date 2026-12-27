# Databricks notebook source
# MAGIC %md
# MAGIC 3. Practical implementation
# MAGIC
# MAGIC
# MAGIC Step 1 – Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T

import uuid

print("Step 56 - Streaming Source Configuration")
print("Libraries imported successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 2 – Configure the existing project catalog and schemas

# COMMAND ----------

CATALOG = "insurance_dev"

LANDING_SCHEMA = "landing"
OPERATIONS_SCHEMA = "operations"

display(spark.sql("SHOW CATALOGS"))

display(
    spark.sql(f"SHOW SCHEMAS IN {CATALOG}")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 3 – Find existing Unity Catalog Volumes

# COMMAND ----------

landing_volumes = spark.sql(
    f"SHOW VOLUMES IN {CATALOG}.{LANDING_SCHEMA}"
)

operations_volumes = spark.sql(
    f"SHOW VOLUMES IN {CATALOG}.{OPERATIONS_SCHEMA}"
)

print("LANDING VOLUMES")
display(landing_volumes)

print("OPERATIONS VOLUMES")
display(operations_volumes)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 4 – Configure the actual Volume names

# COMMAND ----------

SOURCE_VOLUME_NAME = "incoming_files"
OPERATIONS_VOLUME_NAME = "checkpoints"

if "REPLACE_" in SOURCE_VOLUME_NAME:
    raise ValueError("Enter the actual Landing Volume name.")

if "REPLACE_" in OPERATIONS_VOLUME_NAME:
    raise ValueError("Enter the actual Operations Volume name.")

SOURCE_VOLUME_ROOT = (
    f"/Volumes/{CATALOG}/{LANDING_SCHEMA}/{SOURCE_VOLUME_NAME}"
)

OPERATIONS_VOLUME_ROOT = (
    f"/Volumes/{CATALOG}/{OPERATIONS_SCHEMA}/{OPERATIONS_VOLUME_NAME}"
)

print("Source Volume:", SOURCE_VOLUME_ROOT)
print("Operations Volume:", OPERATIONS_VOLUME_ROOT)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate that both paths are accessible:

# COMMAND ----------

print("SOURCE VOLUME CONTENTS")
display(dbutils.fs.ls(SOURCE_VOLUME_ROOT))

print("OPERATIONS VOLUME CONTENTS")
display(dbutils.fs.ls(OPERATIONS_VOLUME_ROOT))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 5 – Discover JSONL files

# COMMAND ----------

def list_files_recursive(root_path, max_depth=6):

    files = []
    stack = [(root_path, 0)]

    while stack:

        current_path, depth = stack.pop()

        try:
            items = dbutils.fs.ls(current_path)

            for item in items:

                if item.isDir():

                    if depth < max_depth:
                        stack.append((item.path, depth + 1))

                else:
                    files.append(item.path)

        except Exception as e:
            print("Unable to inspect:", current_path)
            print("Reason:", str(e))

    return sorted(files)


all_source_files = list_files_recursive(
    SOURCE_VOLUME_ROOT,
    max_depth=6
)

file_schema = T.StructType([
    T.StructField("file_path", T.StringType(), False)
])

files_df = spark.createDataFrame(
    [(path,) for path in all_source_files],
    schema=file_schema
)

display(files_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Filter JSONL files:

# COMMAND ----------

jsonl_files = [
    path
    for path in all_source_files
    if path.lower().endswith(".jsonl")
]

print("Total JSONL files found:", len(jsonl_files))

jsonl_df = spark.createDataFrame(
    [(path,) for path in jsonl_files],
    schema=file_schema
)

display(jsonl_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6 – Select the payment event files

# COMMAND ----------

payment_event_candidates = [
    path
    for path in jsonl_files
    if "payment" in path.lower()
    and "event" in path.lower()
]

print("Payment event candidates:")
for path in payment_event_candidates:
    print(path)

# COMMAND ----------

# MAGIC %md
# MAGIC If the actual file is named differently, select its exact path from the jsonl_df output.

# COMMAND ----------

SOURCE_FILES = payment_event_candidates

if not SOURCE_FILES:
    raise ValueError(
        "No payment event JSONL file found. "
        "Select the actual JSONL file path from the previous output."
    )

missing_files = [
    path for path in SOURCE_FILES
    if path not in all_source_files
]

if missing_files:
    raise ValueError(f"Files not found in Volume: {missing_files}")

source_directories = sorted({
    path.rsplit("/", 1)[0]
    for path in SOURCE_FILES
})

if len(source_directories) != 1:
    raise ValueError(
        "Selected files must be from one source directory "
        "for this streaming source configuration."
    )

SOURCE_DIR = source_directories[0]

print("Selected source files:", len(SOURCE_FILES))
print("Source directory:", SOURCE_DIR)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7 – Inspect raw JSONL records

# COMMAND ----------

raw_events_df = spark.read.text(SOURCE_FILES)

print("Raw JSONL records")
display(raw_events_df.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8 – Read and infer the JSON schema

# COMMAND ----------

payment_events_df = (
    spark.read
    .option("mode", "PERMISSIVE")
    .option(
        "columnNameOfCorruptRecord",
        "_corrupt_record"
    )
    .json(SOURCE_FILES)
)

print("Inferred JSON schema:")
payment_events_df.printSchema()

display(payment_events_df.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9 – Validate the expected source columns

# COMMAND ----------

REQUIRED_COLUMNS = [
    "payment_id",
    "policy_id",
    "schedule_id",
    "amount",
    "currency",
    "payment_date",
    "updated_at"
]

actual_columns = set(payment_events_df.columns)

missing_columns = [
    column
    for column in REQUIRED_COLUMNS
    if column not in actual_columns
]

schema_rows = []

for column in REQUIRED_COLUMNS:

    if column in actual_columns:

        actual_type = (
            payment_events_df.schema[column]
            .dataType.simpleString()
        )

        status = "PASS"

    else:
        actual_type = "MISSING"
        status = "FAIL"

    schema_rows.append(
        (column, actual_type, status)
    )

schema_report = spark.createDataFrame(
    schema_rows,
    [
        "column_name",
        "actual_data_type",
        "validation_status"
    ]
)

display(schema_report)

print("Missing columns:", missing_columns)

# COMMAND ----------

# MAGIC %md
# MAGIC Check the record and corrupt-record counts:

# COMMAND ----------

total_records = payment_events_df.count()

if "_corrupt_record" in payment_events_df.columns:

    corrupt_records = (
        payment_events_df
        .filter(F.col("_corrupt_record").isNotNull())
        .count()
    )

else:
    corrupt_records = 0

print("Total records:", total_records)
print("Corrupt records:", corrupt_records)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10 – Configure schema and checkpoint locations

# COMMAND ----------

STREAMING_ROOT = (
    f"{OPERATIONS_VOLUME_ROOT}/fwd_insurance/streaming"
)

SCHEMA_LOCATION = (
    f"{STREAMING_ROOT}/schema/premium_payment_events"
)

CHECKPOINT_LOCATION = (
    f"{STREAMING_ROOT}/checkpoints/premium_payment_events"
)

print("Schema Location:", SCHEMA_LOCATION)
print("Checkpoint Location:", CHECKPOINT_LOCATION)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate that they are separate:

# COMMAND ----------

if SCHEMA_LOCATION == CHECKPOINT_LOCATION:
    raise ValueError(
        "Schema and checkpoint locations must be separate."
    )

if (
    SCHEMA_LOCATION.startswith(CHECKPOINT_LOCATION + "/")
    or CHECKPOINT_LOCATION.startswith(SCHEMA_LOCATION + "/")
):
    raise ValueError(
        "Schema and checkpoint paths must not overlap."
    )

print("Schema and checkpoint paths are separate.")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11 – Validate write permissions

# COMMAND ----------

def validate_write_access(path):

    dbutils.fs.mkdirs(path)

    probe_file = (
        f"{path}/_write_probe_{uuid.uuid4().hex}.txt"
    )

    dbutils.fs.put(
        probe_file,
        "Databricks streaming permission test",
        True
    )

    dbutils.fs.rm(probe_file)

    return True


schema_write_access = validate_write_access(
    SCHEMA_LOCATION
)

checkpoint_write_access = validate_write_access(
    CHECKPOINT_LOCATION
)

print("Schema write access:", schema_write_access)
print("Checkpoint write access:", checkpoint_write_access)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12 – Build the final streaming source configuration

# COMMAND ----------

STREAMING_SOURCE_CONFIG = {
    "project": "FWD Insurance",
    "catalog": CATALOG,
    "source_format": "json",
    "source_directory": SOURCE_DIR,
    "source_file_count": len(SOURCE_FILES),
    "schema_location": SCHEMA_LOCATION,
    "checkpoint_location": CHECKPOINT_LOCATION,
    "planned_bronze_table":
        "insurance_dev.bronze.premium_payment_events_raw",
    "streaming_query_started": False
}

config_rows = [
    (key, str(value))
    for key, value in STREAMING_SOURCE_CONFIG.items()
]

config_df = spark.createDataFrame(
    config_rows,
    ["configuration_key", "configuration_value"]
)

display(config_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 13 – Final readiness validation

# COMMAND ----------

readiness_checks = [
    (
        "Source files discovered",
        len(SOURCE_FILES) > 0
    ),
    (
        "Source records available",
        total_records > 0
    ),
    (
        "Required columns available",
        len(missing_columns) == 0
    ),
    (
        "No corrupt JSON records",
        corrupt_records == 0
    ),
    (
        "Schema location writable",
        schema_write_access
    ),
    (
        "Checkpoint location writable",
        checkpoint_write_access
    )
]

readiness_df = spark.createDataFrame(
    readiness_checks,
    ["validation", "passed"]
)

display(readiness_df)

STEP56_READY = all(
    passed for _, passed in readiness_checks
)

print("STEP 56 READY:", STEP56_READY)

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Important troubleshooting

# COMMAND ----------

# %sql
# GRANT USE CATALOG
# ON CATALOG insurance_dev
# TO `<principal>`;

# GRANT USE SCHEMA
# ON SCHEMA insurance_dev.landing
# TO `<principal>`;

# GRANT READ VOLUME
# ON VOLUME insurance_dev.landing.<source_volume>
# TO `<principal>`;

# GRANT USE SCHEMA
# ON SCHEMA insurance_dev.operations
# TO `<principal>`;

# GRANT READ VOLUME, WRITE VOLUME
# ON VOLUME insurance_dev.operations.<operations_volume>
# TO `<principal>`;