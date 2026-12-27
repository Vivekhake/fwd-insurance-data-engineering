# Databricks notebook source
# MAGIC %md
# MAGIC To define a common base path that can be reused for all source datasets.

# COMMAND ----------

source_path = "/Volumes/insurance_dev/landing/source_files"

# COMMAND ----------

# MAGIC %md
# MAGIC Only checking the total file count is not sufficient.
# MAGIC
# MAGIC Suppose we expect 11 files, but one customer file is missing and an unexpected file is available. The total count will still be 11.

# COMMAND ----------

expected_files = [
    "database/customer/customer.csv",
    "database/policy/policy.csv",
    "database/insurance_product/insurance_product.csv",
    "database/agent/agent.csv",
    "database/claims/claims.csv",
    "csv/campaign/campaign.csv",
    "csv/campaign_customer/campaign_customer.csv",
    "csv/telecaller/telecaller.csv",
    "csv/telecaller_activity/telecaller_activity.csv",
    "api/premium_details/premium_details.json",
    "api/policy_payment_schedule/policy_payment_schedule.json"
]

# COMMAND ----------

# MAGIC %md
# MAGIC It checks whether the specified path exists and represents a file.

# COMMAND ----------

import os

for file in expected_files:

    file_path = f"{source_path}/{file}"

    if os.path.isfile(file_path):
        print(file, ":- AVAILABLE")

    else:
        print(file, "MISSING")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate file size
# MAGIC A file may arrive successfully but contain zero bytes because of a source extraction failure.
# MAGIC However, a non-zero file size does not guarantee that the file contains valid records. A CSV file containing only headers can also have a non-zero size.
# MAGIC We will validate record counts separately.

# COMMAND ----------

for file in expected_files:

    file_path = f"{source_path}/{file}"

    if os.path.isfile(file_path):

        file_size = os.path.getsize(file_path)

        if file_size == 0:
            print(file, "EMPTY FILE")

        else:
            print(file, file_size, "Bytes")

    else:
        print(file, "MISSING")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate file extensions
# MAGIC Different file formats require different ingestion configurations.

# COMMAND ----------

allowed_extensions = [".csv", ".json"]

for file in expected_files:

    extension = os.path.splitext(file)[1].lower()

    if extension in allowed_extensions:
        print(file, "VALID EXTENSION")

    else:
        print(file, "INVALID EXTENSION")

# COMMAND ----------

# MAGIC %md
# MAGIC Create reusable file validation function
# MAGIC Why are we using a function?
# MAGIC - Code reusability.
# MAGIC - Avoid duplicate code.
# MAGIC - Centralized validation logic.
# MAGIC - Easy maintenance.
# MAGIC - Consistent validation across all source systems.
# MAGIC
# MAGIC Why are we using try-except?
# MAGIC If an unexpected error occurs while checking a file, we capture the error instead of immediately stopping the entire validation loop.

# COMMAND ----------

import os

def validate_file(file_path):

    try:

        if not os.path.isfile(file_path):
            return "FAILED", "File not found", 0

        file_size = os.path.getsize(file_path)

        if file_size == 0:
            return "FAILED", "Empty file", 0

        extension = os.path.splitext(file_path)[1].lower()

        if extension not in [".csv", ".json"]:
            return "FAILED", "Invalid extension", file_size

        return "PASSED", "Basic file validation successful", file_size

    except Exception as e:

        return "FAILED", str(e), 0

# COMMAND ----------

# MAGIC %md
# MAGIC Execute validation for all source files
# MAGIC Convert the validation results into a PySpark DataFrame.

# COMMAND ----------

validation_results = []

for file in expected_files:

    file_path = f"{source_path}/{file}"

    status, message, file_size = validate_file(file_path)

    validation_results.append(
        (file, file_size, status, message)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Illustrative output; actual file sizes will depend on your uploaded files.

# COMMAND ----------

validation_df = spark.createDataFrame(
    validation_results,
    [
        "file_name",
        "file_size_bytes",
        "validation_status",
        "validation_message"
    ]
)

display(validation_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Add validation timestamp

# COMMAND ----------

from pyspark.sql.functions import current_timestamp

validation_df = validation_df.withColumn(
    "validation_timestamp",
    current_timestamp()
)

display(validation_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Store validation results in Delta table

# COMMAND ----------

(
    validation_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(
        "insurance_dev.operations.file_validation_log"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM insurance_dev.operations.file_validation_log;

# COMMAND ----------

# MAGIC %md
# MAGIC  Stop pipeline if mandatory files fail

# COMMAND ----------

from pyspark.sql.functions import col

failed_count = validation_df.filter(
    col("validation_status") == "FAILED"
).count()

if failed_count > 0:

    raise RuntimeError(
        f"Source validation failed for {failed_count} files"
    )

else:

    print("All basic file validations passed")

# COMMAND ----------

