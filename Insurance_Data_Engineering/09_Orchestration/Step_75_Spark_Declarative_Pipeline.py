# Databricks notebook source
# MAGIC %md
# MAGIC 4. Before implementation – check the existing Bronze table

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.bronze.premium_details_raw
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC Check the schema:

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE insurance_dev.bronze.premium_details_raw;

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Design the FWD pipeline
# MAGIC
# MAGIC Existing Bronze table
# MAGIC
# MAGIC insurance_dev.bronze.premium_details_raw
# MAGIC
# MAGIC Raw premium payment records
# MAGIC
# MAGIC Silver materialized view
# MAGIC
# MAGIC insurance_dev.silver.fwd_premium_silver_sdp_demo
# MAGIC
# MAGIC Validated and cleaned premium records
# MAGIC
# MAGIC Gold materialized view
# MAGIC
# MAGIC insurance_dev.gold.fwd_premium_summary_sdp_demo
# MAGIC
# MAGIC Currency-wise premium business summary

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Create the pipeline in Databricks
# MAGIC
# MAGIC 1. Open your Databricks workspace.
# MAGIC
# MAGIC 2. Open Jobs & Pipelines.
# MAGIC
# MAGIC 3. Select Create and choose ETL Pipeline or the equivalent Lakeflow 
# MAGIC pipeline creation option in your workspace.
# MAGIC
# MAGIC 4. Set the pipeline name to:
# MAGIC fwd_insurance_step75_sdp_demo
# MAGIC
# MAGIC 5. Select Python as the development language.
# MAGIC
# MAGIC 6. Set the target catalog to insurance_dev.
# MAGIC
# MAGIC 7. Set the target schema to operations for the pipeline's default publishing location, if your workspace setup supports this configuration.
# MAGIC
# MAGIC 8. Add the source file or notebook containing the pipeline code.
# MAGIC
# MAGIC 9. Save the configuration.

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Practical implementation – create the Silver dataset

# COMMAND ----------

# MAGIC %md
# MAGIC Add this code to the Step 75 pipeline source:

# COMMAND ----------


from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="fwd_premium_silver_sdp_demo",
    comment="Cleaned FWD premium payment records for Step 75 practice"
)
def fwd_premium_silver_sdp_demo():

    # Step 1: Read Bronze source table
    bronze_df = spark.read.table(
        "insurance_dev.bronze.premium_details_raw"
    )

    # Step 2: Select required business and metadata columns
    silver_df = (
        bronze_df
        .select(
            "payment_id",
            "policy_id",
            "schedule_id",
            "amount",
            "currency",
            "payment_date",
            "updated_at",
            "_source_system",
            "_source_file",
            "_ingestion_timestamp",
            "_ingestion_date",
            "_batch_id",
            "_load_type"
        )

        # Step 3: Standardize currency
        .withColumn(
            "currency",
            F.upper(F.trim(F.col("currency")))
        )

        # Step 4: Convert payment date
        .withColumn(
            "payment_date",
            F.to_date(F.col("payment_date"))
        )

        # Step 5: Apply data quality rules
        .filter(
            F.col("payment_id").isNotNull()
            & F.col("policy_id").isNotNull()
            & F.col("amount").isNotNull()
            & (F.col("amount") >= 0)
            & F.col("payment_date").isNotNull()
        )
    )

    # Step 6: Return transformed DataFrame
    return silver_df


# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE insurance_dev.bronze.premium_details_raw;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS bronze_count
# MAGIC FROM insurance_dev.bronze.premium_details_raw;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.bronze.premium_details_raw
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Practical implementation – create the Gold dataset

# COMMAND ----------

# MAGIC %md
# MAGIC Add this second dataset definition to the same pipeline source:

# COMMAND ----------

@dp.materialized_view(
    name="insurance_dev.gold.fwd_premium_summary_sdp_demo",
    comment="Monthly premium payment summary by currency"
)
def fwd_premium_summary_sdp_demo():

    silver_df = spark.read.table(
        "insurance_dev.silver.fwd_premium_silver_sdp_demo"
    )

    gold_df = (
        silver_df
        .withColumn(
            "payment_month",
            F.date_trunc("month", F.col("payment_date"))
        )
        .groupBy(
            "payment_month",
            "currency"
        )
        .agg(
            F.countDistinct("payment_id").alias("total_payments"),
            F.sum("amount").alias("total_premium_amount")
        )
    )

    return gold_df

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Run and validate the pipeline
# MAGIC After adding both definitions:
# MAGIC
# MAGIC 1. Save the pipeline source.
# MAGIC
# MAGIC 2. Open the pipeline configuration.
# MAGIC
# MAGIC 3. Confirm the source is attached.
# MAGIC
# MAGIC 4. Confirm the pipeline has permission to read Bronze and create 
# MAGIC objects in Silver and Gold.
# MAGIC
# MAGIC 5. Start a pipeline update.
# MAGIC
# MAGIC 6. Open the pipeline graph and inspect the Silver and Gold nodes.
# MAGIC
# MAGIC 7. Review any failed expectations or execution errors.

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Silver

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.silver.fwd_premium_silver_sdp_demo
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Gold

# COMMAND ----------

# DBTITLE 1,Query operations.fwd_premium_summary_sdp_demo
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.operations.fwd_premium_summary_sdp_demo
# MAGIC ORDER BY payment_month DESC, currency;

# COMMAND ----------

# MAGIC %md
# MAGIC Validate totals

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     currency,
# MAGIC     COUNT(*) AS payment_rows,
# MAGIC     SUM(amount) AS total_amount
# MAGIC FROM insurance_dev.silver.fwd_premium_silver_sdp_demo
# MAGIC GROUP BY currency;

# COMMAND ----------

# MAGIC %md
# MAGIC 12. Data quality testing
# MAGIC
# MAGIC Test the Silver dataset after the pipeline update.
# MAGIC
# MAGIC Test 1 – Check null payment IDs

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS invalid_payment_ids
# MAGIC FROM insurance_dev.silver.fwd_premium_silver_sdp_demo
# MAGIC WHERE payment_id IS NULL;

# COMMAND ----------

# MAGIC %md
# MAGIC Test 2 – Check negative amounts

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS negative_amounts
# MAGIC FROM insurance_dev.silver.fwd_premium_silver_sdp_demo
# MAGIC WHERE amount < 0;

# COMMAND ----------

# MAGIC %md
# MAGIC Test 3 – Check duplicate payment IDs

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     payment_id,
# MAGIC     COUNT(*) AS duplicate_count
# MAGIC FROM insurance_dev.silver.fwd_premium_silver_sdp_demo
# MAGIC GROUP BY payment_id
# MAGIC HAVING COUNT(*) > 1;