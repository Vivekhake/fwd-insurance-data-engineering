# Databricks notebook source
# MAGIC %md
# MAGIC 3. Unity Catalog automatic lineage

# COMMAND ----------

# MAGIC %md
# MAGIC 4. Practical implementation – inspect table lineage

# COMMAND ----------

# MAGIC %md
# MAGIC Step 4.1 – Check whether lineage system tables are accessible

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM system.access.table_lineage
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 4.2 – Find lineage for FWD project tables

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     event_time,
# MAGIC     entity_type,
# MAGIC     entity_id,
# MAGIC     entity_run_id,
# MAGIC     source_table_full_name,
# MAGIC     target_table_full_name,
# MAGIC     created_by,
# MAGIC     direct_access
# MAGIC FROM system.access.table_lineage
# MAGIC WHERE
# MAGIC     source_table_catalog = 'insurance_dev'
# MAGIC     OR target_table_catalog = 'insurance_dev'
# MAGIC ORDER BY event_time DESC
# MAGIC LIMIT 100;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 4.3 – Find column-level lineage

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     event_time,
# MAGIC     source_table_full_name,
# MAGIC     source_column_name,
# MAGIC     target_table_full_name,
# MAGIC     target_column_name,
# MAGIC     created_by
# MAGIC FROM system.access.column_lineage
# MAGIC WHERE
# MAGIC     source_table_catalog = 'insurance_dev'
# MAGIC     OR target_table_catalog = 'insurance_dev'
# MAGIC ORDER BY event_time DESC
# MAGIC LIMIT 100;

# COMMAND ----------

# MAGIC %md
# MAGIC 5. View lineage in the Databricks UI
# MAGIC
# MAGIC Catalog Explorer workflow
# MAGIC
# MAGIC 1. Open your Databricks workspace.
# MAGIC
# MAGIC 2. Open Catalog from the left navigation.
# MAGIC
# MAGIC 3. Select catalog insurance_dev.
# MAGIC
# MAGIC 4. Open the required schema, such as bronze, silver or gold.
# MAGIC
# MAGIC 5. Select a table.
# MAGIC
# MAGIC 6. Open its Lineage tab.
# MAGIC
# MAGIC 7. Explore upstream and downstream relationships.

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Governance – document your datasets

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6.1 – Add table descriptions

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE EXTENDED
# MAGIC insurance_dev.bronze.premium_details_raw;

# COMMAND ----------

# MAGIC %md
# MAGIC Then document its purpose:

# COMMAND ----------

# MAGIC %sql
# MAGIC COMMENT ON TABLE
# MAGIC insurance_dev.bronze.premium_details_raw
# MAGIC IS 'FWD Insurance Bronze table containing raw premium payment records and ingestion metadata.';

# COMMAND ----------

# MAGIC %md
# MAGIC Document important columns:

# COMMAND ----------

# MAGIC %sql
# MAGIC COMMENT ON COLUMN
# MAGIC insurance_dev.bronze.premium_details_raw.amount
# MAGIC IS 'Premium payment amount received from the source system.';

# COMMAND ----------

# MAGIC %sql
# MAGIC COMMENT ON COLUMN
# MAGIC insurance_dev.bronze.premium_details_raw.updated_at
# MAGIC IS 'Source modification timestamp. Not automatically treated as a reliable event timestamp.';

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6.2 – Create a governance inventory

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC insurance_dev.operations.fwd_data_governance_inventory
# MAGIC (
# MAGIC     asset_name STRING,
# MAGIC     asset_layer STRING,
# MAGIC     business_domain STRING,
# MAGIC     data_owner STRING,
# MAGIC     sensitivity STRING,
# MAGIC     refresh_frequency STRING,
# MAGIC     description STRING,
# MAGIC     review_status STRING,
# MAGIC     created_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO
# MAGIC insurance_dev.operations.fwd_data_governance_inventory
# MAGIC VALUES
# MAGIC (
# MAGIC     'premium_details_raw',
# MAGIC     'BRONZE',
# MAGIC     'Insurance',
# MAGIC     'Insurance Data Engineering',
# MAGIC     'Confidential',
# MAGIC     'Daily',
# MAGIC     'Raw premium payment records',
# MAGIC     'Pending Review',
# MAGIC     current_timestamp()
# MAGIC ),
# MAGIC (
# MAGIC     'premium_silver_demo',
# MAGIC     'SILVER',
# MAGIC     'Insurance',
# MAGIC     'Insurance Data Engineering',
# MAGIC     'Confidential',
# MAGIC     'Daily',
# MAGIC     'Cleaned premium payment records',
# MAGIC     'Pending Review',
# MAGIC     current_timestamp()
# MAGIC ),
# MAGIC (
# MAGIC     'premium_gold_demo',
# MAGIC     'GOLD',
# MAGIC     'Insurance Analytics',
# MAGIC     'Insurance Data Analytics',
# MAGIC     'Internal',
# MAGIC     'Daily',
# MAGIC     'Premium business summary',
# MAGIC     'Pending Review',
# MAGIC     current_timestamp()
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC Validate:

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     asset_name,
# MAGIC     asset_layer,
# MAGIC     business_domain,
# MAGIC     data_owner,
# MAGIC     sensitivity,
# MAGIC     refresh_frequency,
# MAGIC     review_status
# MAGIC FROM insurance_dev.operations.fwd_data_governance_inventory
# MAGIC ORDER BY asset_layer;

# COMMAND ----------

# MAGIC %md
# MAGIC 7. Governance tags and ownership

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Example only: replace with an existing approved group.
# MAGIC ALTER TABLE insurance_dev.operations.fwd_data_governance_inventory
# MAGIC OWNER TO `fwd_data_engineers`;

# COMMAND ----------

# MAGIC %md
# MAGIC 8. Audit and compliance

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM system.access.audit
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC If enabled and accessible, a basic investigation query is:

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     event_time,
# MAGIC     user_identity.email AS user_email,
# MAGIC     service_name,
# MAGIC     action_name
# MAGIC FROM system.access.audit
# MAGIC ORDER BY event_time DESC
# MAGIC LIMIT 100;