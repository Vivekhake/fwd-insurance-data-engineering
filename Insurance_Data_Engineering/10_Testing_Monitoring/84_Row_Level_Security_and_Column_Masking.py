# Databricks notebook source
# MAGIC %md
# MAGIC 2. Databricks implementation options

# COMMAND ----------

# MAGIC %md
# MAGIC 3. Before implementation: inspect the real table

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN insurance_dev.bronze;
# MAGIC
# MAGIC DESCRIBE TABLE insurance_dev.bronze.customer_raw;

# COMMAND ----------

# MAGIC %md
# MAGIC 4. Create a practice table

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG insurance_dev;
# MAGIC USE SCHEMA operations;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS customer_security_demo (
# MAGIC     customer_id INT,
# MAGIC     region_code STRING,
# MAGIC     customer_email STRING,
# MAGIC     customer_phone STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC Insert fake sample records into this dedicated practice table:

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO customer_security_demo
# MAGIC VALUES
# MAGIC (101, 'SG', 'alex@example.com', '9876543210'),
# MAGIC (102, 'SG', 'mia@example.com', '9876543211'),
# MAGIC (103, 'IN', 'raj@example.com', '9876543212'),
# MAGIC (104, 'MY', 'john@example.com', '9876543213'),
# MAGIC (105, 'IN', 'neha@example.com', '9876543214');

# COMMAND ----------

# MAGIC %md
# MAGIC Check the original data as the authorized setup user:

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_dev.operations.customer_security_demo
# MAGIC ORDER BY customer_id;

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Implement row-level security

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE FUNCTION
# MAGIC insurance_dev.operations.fwd_customer_region_filter(
# MAGIC     row_region STRING
# MAGIC )
# MAGIC RETURNS BOOLEAN
# MAGIC RETURN
# MAGIC     is_account_group_member('fwd_uc_admins')
# MAGIC     OR (
# MAGIC         is_account_group_member('fwd_sg_analysts')
# MAGIC         AND row_region = 'SG'
# MAGIC     );

# COMMAND ----------

# MAGIC %md
# MAGIC Now attach the row filter to the practice table:

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE insurance_dev.operations.customer_security_demo
# MAGIC SET ROW FILTER
# MAGIC insurance_dev.operations.fwd_customer_region_filter
# MAGIC ON (region_code);

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Implement column masking

# COMMAND ----------

# MAGIC %md
# MAGIC Create a phone masking function:

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE FUNCTION
# MAGIC insurance_dev.operations.fwd_mask_customer_phone(
# MAGIC     phone_value STRING
# MAGIC )
# MAGIC RETURNS STRING
# MAGIC RETURN
# MAGIC     CASE
# MAGIC         WHEN is_account_group_member(
# MAGIC             'fwd_sensitive_data_readers'
# MAGIC         )
# MAGIC         THEN phone_value
# MAGIC         ELSE concat('******', right(phone_value, 4))
# MAGIC     END;

# COMMAND ----------

# MAGIC %md
# MAGIC Create an email masking function:

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE FUNCTION
# MAGIC insurance_dev.operations.fwd_mask_customer_email(
# MAGIC     email_value STRING
# MAGIC )
# MAGIC RETURNS STRING
# MAGIC RETURN
# MAGIC     CASE
# MAGIC         WHEN is_account_group_member(
# MAGIC             'fwd_sensitive_data_readers'
# MAGIC         )
# MAGIC         THEN email_value
# MAGIC         ELSE regexp_replace(
# MAGIC             email_value,
# MAGIC             '^[^@]+',
# MAGIC             '***'
# MAGIC         )
# MAGIC     END;

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE insurance_dev.operations.customer_security_demo
# MAGIC ALTER COLUMN customer_phone
# MAGIC SET MASK insurance_dev.operations.fwd_mask_customer_phone;

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE insurance_dev.operations.customer_security_demo
# MAGIC ALTER COLUMN customer_email
# MAGIC SET MASK insurance_dev.operations.fwd_mask_customer_email;

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Configure table permissions

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT USE CATALOG
# MAGIC ON CATALOG insurance_dev
# MAGIC TO `fwd_sg_analysts`;
# MAGIC
# MAGIC GRANT USE SCHEMA
# MAGIC ON SCHEMA insurance_dev.operations
# MAGIC TO `fwd_sg_analysts`;
# MAGIC
# MAGIC GRANT SELECT
# MAGIC ON TABLE insurance_dev.operations.customer_security_demo
# MAGIC TO `fwd_sg_analysts`;

# COMMAND ----------

# MAGIC %md
# MAGIC For the sensitive-data group:

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT USE CATALOG
# MAGIC ON CATALOG insurance_dev
# MAGIC TO `fwd_sensitive_data_readers`;
# MAGIC
# MAGIC GRANT USE SCHEMA
# MAGIC ON SCHEMA insurance_dev.operations
# MAGIC TO `fwd_sensitive_data_readers`;
# MAGIC
# MAGIC GRANT SELECT
# MAGIC ON TABLE insurance_dev.operations.customer_security_demo
# MAGIC TO `fwd_sensitive_data_readers`;

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Validate the security policies

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     region_code,
# MAGIC     customer_email,
# MAGIC     customer_phone
# MAGIC FROM insurance_dev.operations.customer_security_demo
# MAGIC ORDER BY customer_id;

# COMMAND ----------

# MAGIC %md
# MAGIC To check the policy definitions and grants, use:

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW CREATE TABLE
# MAGIC insurance_dev.operations.customer_security_demo;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GRANTS ON TABLE
# MAGIC insurance_dev.operations.customer_security_demo;

# COMMAND ----------

# MAGIC %md
# MAGIC To check function definitions:

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE FUNCTION EXTENDED
# MAGIC insurance_dev.operations.fwd_customer_region_filter;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE FUNCTION EXTENDED
# MAGIC insurance_dev.operations.fwd_mask_customer_phone;

# COMMAND ----------

# MAGIC %md
# MAGIC 9. Troubleshooting