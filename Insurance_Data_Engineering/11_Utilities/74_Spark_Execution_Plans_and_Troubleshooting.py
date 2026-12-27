# Databricks notebook source
# MAGIC %md
# MAGIC 3. Prepare a safe FWD practice dataset

# COMMAND ----------

from pyspark.sql import functions as F

practice_df = (
    spark.range(0, 500000)
    .withColumn(
        "payment_id",
        (F.col("id") + 100000).cast("long")
    )
    .withColumn(
        "policy_id",
        (F.col("id") % 10000 + 1).cast("long")
    )
    .withColumn(
        "customer_id",
        (F.col("id") % 5000 + 1).cast("long")
    )
    .withColumn(
        "amount",
        ((F.col("id") % 5000) + 1000).cast("double")
    )
    .withColumn(
        "payment_year",
        F.when(F.col("id") % 2 == 0, 2025)
         .otherwise(2026)
    )
    .withColumn(
        "payment_status",
        F.when(F.col("id") % 10 == 0, "PENDING")
         .otherwise("PAID")
    )
    .drop("id")
)

practice_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "insurance_dev.operations.spark_execution_plan_demo"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC 4. Validate the practice table

# COMMAND ----------

df = spark.table(
    "insurance_dev.operations.spark_execution_plan_demo"
)

df.printSchema()

df.count()

display(
    df.groupBy("payment_status")
      .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Logical plan vs physical plan

# COMMAND ----------

premium_report = (
    df.filter(F.col("payment_status") == "PAID")
      .filter(F.col("payment_year") == 2026)
      .groupBy("policy_id")
      .agg(
          F.sum("amount").alias("total_premium"),
          F.count("*").alias("payment_count")
      )
      .orderBy(F.desc("total_premium"))
)

display(premium_report)

# COMMAND ----------

# MAGIC %md
# MAGIC Now inspect the logical plan:

# COMMAND ----------

premium_report.explain("extended")

# COMMAND ----------

# MAGIC %md
# MAGIC What does the Catalyst Optimizer do?
# MAGIC
# MAGIC Catalyst is Spark SQL's query optimization framework. It can apply optimizations such as:
# MAGIC
# MAGIC - Predicate pushdown: Push eligible filters closer to the data scan.
# MAGIC
# MAGIC - Column pruning: Read only the columns required by the query.
# MAGIC
# MAGIC - Constant folding: Evaluate constant expressions before execution.
# MAGIC
# MAGIC - Filter simplification: Simplify eligible filter conditions.
# MAGIC
# MAGIC - Join optimization: Choose or improve join strategies where 
# MAGIC possible.
# MAGIC
# MAGIC Example:

# COMMAND ----------

df.select(
    "policy_id",
    "amount"
).filter(
    F.col("payment_status") == "PAID"
).explain("extended")

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Understand the physical plan
# MAGIC
# MAGIC Run:

# COMMAND ----------

premium_report.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Understand Exchange and shuffle with a practical example

# COMMAND ----------

policy_aggregation = (
    df.groupBy("policy_id")
      .agg(
          F.sum("amount").alias("total_premium")
      )
)

policy_aggregation.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Whole-stage code generation

# COMMAND ----------

premium_report.explain("codegen")

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Troubleshoot an intentionally inefficient query

# COMMAND ----------

# Less efficient pattern for this report
all_payments = spark.table(
    "insurance_dev.operations.spark_execution_plan_demo"
)

all_payments.count()

bad_report = (
    all_payments
    .groupBy("policy_id")
    .agg(F.sum("amount").alias("total_premium"))
    .filter(F.col("total_premium") > 100000)
)

bad_report.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC Improve the query by selecting only required columns and applying filters before aggregation:

# COMMAND ----------

good_report = (
    spark.table(
        "insurance_dev.operations.spark_execution_plan_demo"
    )
    .filter(F.col("payment_status") == "PAID")
    .filter(F.col("payment_year") == 2026)
    .select("policy_id", "amount")
    .groupBy("policy_id")
    .agg(F.sum("amount").alias("total_premium"))
    .filter(F.col("total_premium") > 100000)
)

good_report.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC - 10. Spark UI – investigate slow execution
# MAGIC
# MAGIC Databricks notebook procedure:
# MAGIC
# MAGIC 1. Run the good_report query using an action:

# COMMAND ----------

good_report.collect()

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Practical troubleshooting scenarios
# MAGIC
# MAGIC Scenario A: Query is slow because of a large shuffle
# MAGIC
# MAGIC Problem: The premium aggregation takes too long.
# MAGIC
# MAGIC Investigation:

# COMMAND ----------

premium_report.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario B: Query reads unnecessary columns
# MAGIC
# MAGIC Problem: The report needs only policy ID and amount, but the 
# MAGIC
# MAGIC developer reads every column.
# MAGIC
# MAGIC Solution:

# COMMAND ----------

df.select(
    "policy_id",
    "amount"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario C: One task takes much longer than others
# MAGIC
# MAGIC Problem: Most tasks finish quickly, but one task runs for a long time.
# MAGIC
# MAGIC Investigation:
# MAGIC
# MAGIC - Compare task durations.
# MAGIC
# MAGIC - Compare records processed per task.
# MAGIC
# MAGIC - Check whether one policy ID has disproportionately many records.
# MAGIC
# MAGIC - Inspect the final adaptive plan if AQE is enabled.
# MAGIC
# MAGIC Possible solution: Apply an appropriate skew-handling technique, such as AQE skew optimization or salting where justified.

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario D: Sort operation is expensive
# MAGIC
# MAGIC Problem: The report sorts millions of records even though the business only needs the top 10 policies.
# MAGIC
# MAGIC Possible improvement:

# COMMAND ----------

top_10_policies = (
    df.groupBy("policy_id")
      .agg(F.sum("amount").alias("total_premium"))
      .orderBy(F.desc("total_premium"))
      .limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario E: Join is expensive
# MAGIC
# MAGIC Problem: A large premium table is joined with a customer table.
# MAGIC
# MAGIC Investigation:

# COMMAND ----------

joined_df.explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC 12. AQE – understand the final execution plan

# COMMAND ----------

spark.conf.get(
    "spark.sql.adaptive.enabled"
)