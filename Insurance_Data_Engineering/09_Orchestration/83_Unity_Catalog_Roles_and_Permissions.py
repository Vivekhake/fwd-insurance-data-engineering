# Databricks notebook source
# MAGIC %md
# MAGIC 3. Understand the main Unity Catalog privileges

# COMMAND ----------

# MAGIC %md
# MAGIC 4. Create a role-based access design for FWD

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Understand the permissions required for each operation

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.gold.premium_outstanding;

# COMMAND ----------

# MAGIC %md
# MAGIC The analyst needs three permissions:

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Practical implementation – grant analyst read-only access

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6.1 – Allow catalog usage

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT USE CATALOG
# MAGIC ON CATALOG insurance_dev
# MAGIC TO `fwd_data_analysts`;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6.2 – Allow Gold and Mart schema usage

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT USE SCHEMA
# MAGIC ON SCHEMA insurance_dev.gold
# MAGIC TO `fwd_data_analysts`;
# MAGIC
# MAGIC GRANT USE SCHEMA
# MAGIC ON SCHEMA insurance_dev.mart
# MAGIC TO `fwd_data_analysts`;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6.3 – Grant read-only access

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT SELECT
# MAGIC ON SCHEMA insurance_dev.gold
# MAGIC TO `fwd_data_analysts`;
# MAGIC
# MAGIC GRANT SELECT
# MAGIC ON SCHEMA insurance_dev.mart
# MAGIC TO `fwd_data_analysts`;

# COMMAND ----------

# MAGIC %md
# MAGIC If an analyst should read only one particular table, grant SELECT on that table instead:

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT SELECT
# MAGIC ON TABLE insurance_dev.gold.premium_outstanding
# MAGIC TO `fwd_data_analysts`;

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Practical implementation – Data Engineer permissions
# MAGIC
# MAGIC Step 7.1 – Bronze read access

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT USE CATALOG
# MAGIC ON CATALOG insurance_dev
# MAGIC TO `fwd_data_engineers`;
# MAGIC
# MAGIC GRANT USE SCHEMA
# MAGIC ON SCHEMA insurance_dev.bronze
# MAGIC TO `fwd_data_engineers`;
# MAGIC
# MAGIC GRANT SELECT
# MAGIC ON SCHEMA insurance_dev.bronze
# MAGIC TO `fwd_data_engineers`;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7.2 – Silver read and write access

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT USE SCHEMA
# MAGIC ON SCHEMA insurance_dev.silver
# MAGIC TO `fwd_data_engineers`;
# MAGIC
# MAGIC GRANT SELECT, MODIFY
# MAGIC ON SCHEMA insurance_dev.silver
# MAGIC TO `fwd_data_engineers`;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7.3 – Allow table creation in Silver

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT CREATE TABLE
# MAGIC ON SCHEMA insurance_dev.silver
# MAGIC TO `fwd_data_engineers`;

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Give the service principal permission to run production jobs

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT USE CATALOG
# MAGIC ON CATALOG insurance_dev
# MAGIC TO `fwd_insurance_job_sp`;
# MAGIC
# MAGIC GRANT USE SCHEMA
# MAGIC ON SCHEMA insurance_dev.bronze
# MAGIC TO `fwd_insurance_job_sp`;
# MAGIC
# MAGIC GRANT SELECT
# MAGIC ON SCHEMA insurance_dev.bronze
# MAGIC TO `fwd_insurance_job_sp`;

# COMMAND ----------

# MAGIC %md
# MAGIC Allow access to the Silver target schema:

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT USE SCHEMA
# MAGIC ON SCHEMA insurance_dev.silver
# MAGIC TO `fwd_insurance_job_sp`;
# MAGIC
# MAGIC GRANT SELECT, MODIFY
# MAGIC ON SCHEMA insurance_dev.silver
# MAGIC TO `fwd_insurance_job_sp`;

# COMMAND ----------

# MAGIC %md
# MAGIC If the job also publishes Gold tables:

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT USE SCHEMA
# MAGIC ON SCHEMA insurance_dev.gold
# MAGIC TO `fwd_insurance_job_sp`;
# MAGIC
# MAGIC GRANT SELECT, MODIFY
# MAGIC ON TABLE insurance_dev.gold.premium_outstanding
# MAGIC TO `fwd_insurance_job_sp`;

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Configure the Unity Catalog administrator group

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT MANAGE
# MAGIC ON CATALOG insurance_dev
# MAGIC TO `fwd_uc_admins`;

# COMMAND ----------

# MAGIC %md
# MAGIC 10. Understand privilege inheritance

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT SELECT
# MAGIC ON SCHEMA insurance_dev.gold
# MAGIC TO `fwd_data_analysts`;

# COMMAND ----------

# MAGIC %md
# MAGIC 11. Inspect existing permissions using SHOW GRANTS
# MAGIC
# MAGIC Step 11.1 – Catalog permissions

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GRANTS ON CATALOG insurance_dev;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11.2 – Schema permissions

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GRANTS ON SCHEMA insurance_dev.gold;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11.3 – Table permissions

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GRANTS ON TABLE
# MAGIC insurance_dev.gold.premium_outstanding;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11.4 – Inspect grants for a particular principal

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GRANTS
# MAGIC ON SCHEMA insurance_dev.gold;

# COMMAND ----------

# MAGIC %md
# MAGIC  12. Revoke permissions – remove access
# MAGIC
# MAGIC Step 12.1 – Revoke Gold read permission

# COMMAND ----------

# MAGIC %sql
# MAGIC REVOKE SELECT
# MAGIC ON SCHEMA insurance_dev.gold
# MAGIC FROM `fwd_data_analysts`;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12.2 – Revoke Gold schema usage

# COMMAND ----------

# MAGIC %sql
# MAGIC REVOKE USE SCHEMA
# MAGIC ON SCHEMA insurance_dev.gold
# MAGIC FROM `fwd_data_analysts`;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 12.3 – Remove access to the catalog if no longer needed

# COMMAND ----------

# MAGIC %sql
# MAGIC REVOKE USE CATALOG
# MAGIC ON CATALOG insurance_dev
# MAGIC FROM `fwd_data_analysts`;

# COMMAND ----------

# MAGIC %md
# MAGIC 13. Test permissions with practical scenarios

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.gold.premium_outstanding
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC Expected: query succeeds if the analyst has the required permissions and the table exists.
# MAGIC
# MAGIC Example analyst write attempt:

# COMMAND ----------

# MAGIC %sql
# MAGIC UPDATE insurance_dev.gold.premium_outstanding
# MAGIC SET amount = 100
# MAGIC WHERE payment_id = 1001;

# COMMAND ----------

# MAGIC %md
# MAGIC 14. Manage permissions through Catalog Explorer

# COMMAND ----------

# MAGIC %md
# MAGIC UI steps
# MAGIC 1. Open Catalog in Databricks.
# MAGIC 2. Select insurance_dev.
# MAGIC 3. Open the gold schema.
# MAGIC 4. Select a table or schema.
# MAGIC 5. Open Permissions.
# MAGIC 6. Click Grant.
# MAGIC 7. Select the principal.
# MAGIC 8. Select the required privileges.
# MAGIC 9. Save the changes.