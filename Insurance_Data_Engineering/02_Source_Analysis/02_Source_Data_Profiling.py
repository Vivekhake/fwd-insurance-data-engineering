# Databricks notebook source
# MAGIC %md
# MAGIC Step 7.1 – Define source paths
# MAGIC We define reusable paths to avoid hardcoding the same location repeatedly.

# COMMAND ----------

source_path = "/Volumes/insurance_dev/landing/source_files"

customer_path = f"{source_path}/database/customer/customer.csv"

policy_path = f"{source_path}/database/policy/policy.csv"

premium_path = f"{source_path}/api/premium_details/premium_details.json"

# COMMAND ----------

# MAGIC %md
# MAGIC Read Customer CSV

# COMMAND ----------

customer_df = (
    spark.read
    .format("csv")
    .option("header", True)
    .option("inferSchema", False)
    .load(customer_path)
)

display(customer_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7.3 – Check actual customer schema

# COMMAND ----------

customer_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7.4 – Check record and column count

# COMMAND ----------

print("Total Records:", customer_df.count())

print("Total Columns:", len(customer_df.columns))

print("Column Names:", customer_df.columns)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7.5 – Read Policy CSV

# COMMAND ----------

policy_df = (
    spark.read
    .format("csv")
    .option("header", True)
    .option("inferSchema", False)
    .load(policy_path)
)

display(policy_df)

policy_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7.6 – Read JSON API response

# COMMAND ----------

premium_df = (
    spark.read
    .format("json")
    .option("multiLine", True)
    .load(premium_path)
)

display(premium_df)

premium_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Create reusable source reading function

# COMMAND ----------

def read_source_file(file_path, file_format):

    if file_format == "csv":

        return (
            spark.read
            .format("csv")
            .option("header", True)
            .option("inferSchema", False)
            .load(file_path)
        )

    elif file_format == "json":

        return (
            spark.read
            .format("json")
            .option("multiLine", True)
            .load(file_path)
        )

    else:

        raise ValueError(
            f"Unsupported format: {file_format}"
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7.7 – Create source configuration
# MAGIC Why are we creating source configuration?
# MAGIC
# MAGIC Instead of developing 11 separate reading programs, we can use a single program that reads datasets based on configuration.

# COMMAND ----------

source_config = [
    ("customer", "database/customer/customer.csv", "csv"),
    ("policy", "database/policy/policy.csv", "csv"),
    ("insurance_product", "database/insurance_product/insurance_product.csv", "csv"),
    ("agent", "database/agent/agent.csv", "csv"),
    ("claims", "database/claims/claims.csv", "csv"),
    ("campaign", "csv/campaign/campaign.csv", "csv"),
    ("campaign_customer", "csv/campaign_customer/campaign_customer.csv", "csv"),
    ("telecaller", "csv/telecaller/telecaller.csv", "csv"),
    ("telecaller_activity", "csv/telecaller_activity/telecaller_activity.csv", "csv"),
    ("premium_details", "api/premium_details/premium_details.json", "json"),
    ("policy_payment_schedule", "api/policy_payment_schedule/policy_payment_schedule.json", "json")
]

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7.8 – Read all source datasets dynamically

# COMMAND ----------

source_dataframes = {}

for table_name, relative_path, file_format in source_config:

    file_path = f"{source_path}/{relative_path}"

    df = read_source_file(
        file_path,
        file_format
    )

    source_dataframes[table_name] = df

    print(table_name, "READ SUCCESSFULLY")

# COMMAND ----------

# MAGIC %md
# MAGIC Access individual DataFrames:

# COMMAND ----------

display(source_dataframes["customer"])

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Validate actual source record counts

# COMMAND ----------

profile_results = []

for table_name, df in source_dataframes.items():

    profile_results.append(
        (
            table_name,
            df.count(),
            len(df.columns)
        )
    )

profile_df = spark.createDataFrame(
    profile_results,
    [
        "dataset_name",
        "record_count",
        "column_count"
    ]
)

display(profile_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Store source profiling results

# COMMAND ----------

from pyspark.sql.functions import current_timestamp

profile_df = profile_df.withColumn(
    "profiling_timestamp",
    current_timestamp()
)

(
    profile_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(
        "insurance_dev.operations.source_profile_log"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM insurance_dev.operations.source_profile_log;