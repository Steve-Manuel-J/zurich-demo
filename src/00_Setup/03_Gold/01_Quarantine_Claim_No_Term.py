# Databricks notebook source


# COMMAND ----------

# DBTITLE 1,Load shared settings
# MAGIC %run ../00_Run_All/00_Setup_Config

# COMMAND ----------

# DBTITLE 1,Build quarantine.claim_no_term
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE quarantine.claim_no_term
# MAGIC COMMENT 'Quarantine: Guidewire ClaimCenter claims with no bound policy term (PolicyNumber + PolicyEffectiveDate). Excluded from gold.fact_policy_period; checked after every load.'
# MAGIC AS
# MAGIC SELECT c.*,
# MAGIC        'No bound gw_policy term for PolicyNumber + PolicyEffectiveDate' AS quarantine_reason,
# MAGIC        current_timestamp() AS _quarantined_at
# MAGIC FROM bronze.gw_claim c
# MAGIC LEFT ANTI JOIN bronze.gw_policy p
# MAGIC   ON p.PolicyNumber = c.PolicyNumber AND p.PeriodStart = c.PolicyEffectiveDate AND p.PeriodStatus = 'Bound'

# COMMAND ----------

# DBTITLE 1,Quarantine checks
# MAGIC %sql
# MAGIC SELECT 'claims in quarantine' AS check, '354' AS guide, CAST(COUNT(*) AS STRING) AS actual FROM quarantine.claim_no_term
# MAGIC UNION ALL SELECT 'claims matched to a bound term', '646',
# MAGIC   CAST((SELECT COUNT(*) FROM bronze.gw_claim) - COUNT(*) AS STRING) FROM quarantine.claim_no_term
# MAGIC UNION ALL SELECT 'duplicate ClaimNumber', '0', CAST(COUNT(*) - COUNT(DISTINCT ClaimNumber) AS STRING) FROM quarantine.claim_no_term

# COMMAND ----------

# DBTITLE 1,Quarantined claims by policy year
# MAGIC %sql
# MAGIC SELECT YEAR(PolicyEffectiveDate) AS policy_year, COUNT(*) AS claims
# MAGIC FROM quarantine.claim_no_term GROUP BY 1 ORDER BY 1