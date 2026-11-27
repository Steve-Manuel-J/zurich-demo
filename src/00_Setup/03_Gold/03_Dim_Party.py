# Databricks notebook source
# DBTITLE 1,Gold dim_party
# MAGIC %md
# MAGIC # Gold: dim_party
# MAGIC
# MAGIC One row per resolved organisation (536 rows), used three ways from `gold.fact_policy_period`: as customer (`customer_party_key`), broker (`broker_party_key`) and payer (`payer_party_key`). Contacts stay in `silver.contact`, linked by `employer_party_id`.
# MAGIC
# MAGIC | Group | Columns | Rule |
# MAGIC | --- | --- | --- |
# MAGIC | Key and role | `party_key`, `party_role` | `party_key` = `party_id` in `silver.organisation` |
# MAGIC | Description | `party_name`, `trading_name`, `company_reg_no`, `fca_frn`, `sic_code`, `segment`, `town`, `postcode`, `country_code` | From `silver.organisation` |
# MAGIC | Group | `group_party_key`, `group_party_name`, `group_name` | The top parent; a standalone company is its own group. `group_party_name` = the top parent's legal name; `group_name` = Z Horizon group text |
# MAGIC | From the fact | `is_active_customer`, `main_broker_party_key`, `main_broker_party_name`, `gw_accounts`, `zh_records` | Active = at least one policy in force. Main broker = the broker with the largest premium in force for that customer |
# MAGIC
# MAGIC Run after `02_Fact_Policy_Period`.

# COMMAND ----------

# DBTITLE 1,Load shared settings
# MAGIC %run ../00_Run_All/00_Setup_Config

# COMMAND ----------

# DBTITLE 1,Build gold.dim_party
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold.dim_party
# MAGIC COMMENT 'Gold: one row per resolved organisation, used as customer, broker and payer by gold.fact_policy_period. Key: party_key (= silver.organisation.party_id).'
# MAGIC AS
# MAGIC WITH prem AS (                                 -- in-force premium per customer and broker
# MAGIC   SELECT customer_party_key, COALESCE(broker_party_key, 'DIRECT') AS broker_party_key, SUM(written_premium) AS premium
# MAGIC   FROM gold.fact_policy_period WHERE is_in_force GROUP BY 1, 2),
# MAGIC main AS (SELECT customer_party_key, max_by(broker_party_key, premium) AS main_broker FROM prem GROUP BY 1)
# MAGIC SELECT o.party_id AS party_key, o.party_role, o.legal_name AS party_name, o.trading_name, o.company_reg_no, o.fca_frn,
# MAGIC        o.sic_code, o.segment, o.town, o.postcode, o.country_code,
# MAGIC        o.group_party_id AS group_party_key, g.legal_name AS group_party_name, COALESCE(o.group_name, g.group_name) AS group_name,
# MAGIC        m.customer_party_key IS NOT NULL AS is_active_customer,
# MAGIC        NULLIF(m.main_broker, 'DIRECT') AS main_broker_party_key, mb.legal_name AS main_broker_party_name,
# MAGIC        o.gw_accounts, o.zh_records
# MAGIC FROM silver.organisation o
# MAGIC LEFT JOIN silver.organisation g ON g.party_id = o.group_party_id
# MAGIC LEFT JOIN main m ON m.customer_party_key = o.party_id
# MAGIC LEFT JOIN silver.organisation mb ON mb.party_id = NULLIF(m.main_broker, 'DIRECT')   -- main broker name

# COMMAND ----------

# DBTITLE 1,Dim checks and headline KPI H1
# MAGIC %sql
# MAGIC SELECT 'dim_party rows' AS check, '536' AS guide, CAST(COUNT(*) AS STRING) AS actual FROM gold.dim_party
# MAGIC UNION ALL SELECT 'duplicate party_key', '0', CAST(COUNT(*) - COUNT(DISTINCT party_key) AS STRING) FROM gold.dim_party
# MAGIC UNION ALL SELECT 'fact party keys missing from dim', '0', CAST(COUNT(*) AS STRING)
# MAGIC   FROM (SELECT customer_party_key k FROM gold.fact_policy_period UNION SELECT broker_party_key FROM gold.fact_policy_period
# MAGIC         UNION SELECT payer_party_key FROM gold.fact_policy_period) f
# MAGIC   LEFT ANTI JOIN gold.dim_party d ON d.party_key = f.k WHERE f.k IS NOT NULL
# MAGIC UNION ALL SELECT 'H1 active UK customers: companies / groups', '279 / 202',
# MAGIC   CONCAT(COUNT(DISTINCT f.customer_party_key), ' / ', COUNT(DISTINCT d.group_party_key))
# MAGIC   FROM gold.fact_policy_period f JOIN gold.dim_party d ON d.party_key = f.customer_party_key
# MAGIC   WHERE f.is_in_force AND d.country_code = 'GB'

# COMMAND ----------

# DBTITLE 1,H2 active customers by main broker
# MAGIC %sql
# MAGIC -- Guide: Parvfield & Kelmbury 44; Gravgate & Marvmoor 36; Iskmoor & Gorstbrook 34
# MAGIC SELECT COALESCE(b.party_name, 'Direct (no broker)') AS main_broker, COUNT(*) AS active_customers
# MAGIC FROM gold.dim_party c
# MAGIC LEFT JOIN gold.dim_party b ON b.party_key = c.main_broker_party_key
# MAGIC WHERE c.is_active_customer
# MAGIC GROUP BY 1 ORDER BY 2 DESC LIMIT 10