# Databricks notebook source
# DBTITLE 1,Gold fact_policy_period
# MAGIC %md
# MAGIC # Gold: fact_policy_period
# MAGIC
# MAGIC One row per Guidewire policy period (1,000 rows). Party keys come from `silver.party_xref`, so every measure can be cut by the resolved customer, broker and payer.
# MAGIC
# MAGIC | Group | Columns |
# MAGIC | --- | --- |
# MAGIC | Keys | `policy_period_id` (PK); `customer_party_key`, `broker_party_key`, `payer_party_key`, `prior_broker_party_key` -> `gold.dim_party`; each key is followed by its name (`customer_party_name`, `broker_party_name`, `payer_party_name`, `prior_broker_party_name`, from `silver.organisation.legal_name`) |
# MAGIC | Premium | `premium`, `written_premium`, `earned_premium`, `commission_amount`, `sum_insured`, `exposure_years` (bound terms only) |
# MAGIC | Status | `is_in_force` (bound and the as-of date falls in the term), `is_agency_billed` |
# MAGIC | Claims | `claim_count`, `net_incurred`, `large_loss_count`, `large_loss_incurred`, `open_claim_count`, `outstanding_reserve` (claims on the bound term) |
# MAGIC | Billing | `billed_amount`, `paid_amount`, `overdue_amount` (invoices for the term) |
# MAGIC
# MAGIC Uses the SQL session variables `as_of_date` and `large_loss_threshold` from `00_Setup_Config`. Claims with no bound term are in `quarantine.claim_no_term`.

# COMMAND ----------

# DBTITLE 1,Load shared settings
# MAGIC %run ../00_Run_All/00_Setup_Config

# COMMAND ----------

# DBTITLE 1,Build gold.fact_policy_period
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold.fact_policy_period
# MAGIC COMMENT 'Gold: one row per Guidewire policy period with premium, claims and billing measures. Key: policy_period_id. Party keys join to gold.dim_party (customer, broker, payer).'
# MAGIC AS
# MAGIC WITH clm AS (                                  -- claims rolled up to the term they fall in
# MAGIC   SELECT PolicyNumber, PolicyEffectiveDate, COUNT(*) AS claim_count,
# MAGIC          SUM(TotalPaid + OutstandingReserve - RecoveryAmount) AS net_incurred,
# MAGIC          SUM(CASE WHEN TotalPaid + OutstandingReserve - RecoveryAmount >= large_loss_threshold THEN 1 ELSE 0 END) AS large_loss_count,
# MAGIC          SUM(CASE WHEN TotalPaid + OutstandingReserve - RecoveryAmount >= large_loss_threshold
# MAGIC                   THEN TotalPaid + OutstandingReserve - RecoveryAmount ELSE 0 END) AS large_loss_incurred,
# MAGIC          SUM(CASE WHEN ClaimStatus IN ('Open', 'Reopened') THEN 1 ELSE 0 END) AS open_claim_count,
# MAGIC          SUM(OutstandingReserve) AS outstanding_reserve
# MAGIC   FROM bronze.gw_claim GROUP BY PolicyNumber, PolicyEffectiveDate),
# MAGIC inv AS (                                       -- invoices rolled up to the term they bill
# MAGIC   SELECT PolicyNumber, TermNumber, SUM(InvoiceAmount) AS billed_amount, SUM(AmountPaid) AS paid_amount,
# MAGIC          SUM(CASE WHEN InvoiceStatus IN ('Overdue', 'PartPaid') AND DueDate < as_of_date
# MAGIC                   THEN InvoiceAmount - AmountPaid ELSE 0 END) AS overdue_amount,
# MAGIC          MAX(CASE WHEN BillingMethod = 'AgencyBill' THEN 1 ELSE 0 END) = 1 AS is_agency_billed,
# MAGIC          max_by(BillingAccountNumber, InvoiceDate) AS billing_account_number
# MAGIC   FROM bronze.gw_billing GROUP BY PolicyNumber, TermNumber),
# MAGIC p AS (SELECT *, COALESCE(CancellationDate, PeriodEnd) AS term_end, PeriodStatus = 'Bound' AS is_bound FROM bronze.gw_policy)
# MAGIC SELECT p.PolicyPeriodID AS policy_period_id, p.PolicyNumber AS policy_number, p.TermNumber AS term_number,
# MAGIC        p.JobType AS job_type, p.PeriodStatus AS period_status, p.ProductCode AS product_code,
# MAGIC        p.LineOfBusiness AS line_of_business, p.PeriodStart AS period_start, p.PeriodEnd AS period_end,
# MAGIC        p.CancellationDate AS cancellation_date, p.term_end, YEAR(p.PeriodStart) AS uw_year,
# MAGIC        cx.party_id AS customer_party_key, co.legal_name AS customer_party_name,
# MAGIC        bx.party_id AS broker_party_key, bo.legal_name AS broker_party_name,
# MAGIC        px.party_id AS payer_party_key, po.legal_name AS payer_party_name,
# MAGIC        p.AccountNumber AS account_number, p.ProducerCode AS producer_code, inv.billing_account_number,
# MAGIC        p.BasedOnPolicyPeriodID AS prior_policy_period_id, pp.ProducerCode AS prior_producer_code,
# MAGIC        pbx.party_id AS prior_broker_party_key, pbo.legal_name AS prior_broker_party_name,
# MAGIC        p.CustomerSegment AS customer_segment, p.UnderwriterName AS underwriter_name, p.UWOffice AS uw_office,
# MAGIC        p.UWTeam AS uw_team,
# MAGIC        p.TotalPremium AS premium,
# MAGIC        CASE WHEN p.is_bound THEN p.TotalPremium ELSE 0 END AS written_premium,
# MAGIC        CASE WHEN p.is_bound THEN p.TotalSumInsured ELSE 0 END AS sum_insured,
# MAGIC        CASE WHEN p.is_bound THEN p.TotalPremium * p.CommissionPct / 100 ELSE 0 END AS commission_amount,
# MAGIC        p.is_bound AND p.PeriodStart <= as_of_date AND as_of_date < p.term_end AS is_in_force,
# MAGIC        CASE WHEN p.is_bound THEN p.TotalPremium * LEAST(1, GREATEST(0, datediff(as_of_date, p.PeriodStart)
# MAGIC                                                    / datediff(p.term_end, p.PeriodStart))) ELSE 0 END AS earned_premium,
# MAGIC        CASE WHEN p.is_bound THEN GREATEST(0, datediff(LEAST(as_of_date, p.term_end), p.PeriodStart)) / 365.25
# MAGIC             ELSE 0 END AS exposure_years,
# MAGIC        COALESCE(clm.claim_count, 0) AS claim_count, COALESCE(clm.net_incurred, 0) AS net_incurred,
# MAGIC        COALESCE(clm.large_loss_count, 0) AS large_loss_count, COALESCE(clm.large_loss_incurred, 0) AS large_loss_incurred,
# MAGIC        COALESCE(clm.open_claim_count, 0) AS open_claim_count, COALESCE(clm.outstanding_reserve, 0) AS outstanding_reserve,
# MAGIC        COALESCE(inv.billed_amount, 0) AS billed_amount, COALESCE(inv.paid_amount, 0) AS paid_amount,
# MAGIC        COALESCE(inv.overdue_amount, 0) AS overdue_amount, COALESCE(inv.is_agency_billed, FALSE) AS is_agency_billed
# MAGIC FROM p
# MAGIC LEFT JOIN silver.party_xref cx  ON cx.source_system = 'GW_ACCOUNT'  AND cx.source_key = p.AccountNumber
# MAGIC LEFT JOIN silver.party_xref bx  ON bx.source_system = 'GW_PRODUCER' AND bx.source_key = p.ProducerCode
# MAGIC LEFT JOIN bronze.gw_policy  pp  ON pp.PolicyPeriodID = p.BasedOnPolicyPeriodID
# MAGIC LEFT JOIN silver.party_xref pbx ON pbx.source_system = 'GW_PRODUCER' AND pbx.source_key = pp.ProducerCode
# MAGIC LEFT JOIN clm ON p.is_bound AND clm.PolicyNumber = p.PolicyNumber AND clm.PolicyEffectiveDate = p.PeriodStart
# MAGIC LEFT JOIN inv ON p.is_bound AND inv.PolicyNumber = p.PolicyNumber AND inv.TermNumber = p.TermNumber
# MAGIC LEFT JOIN silver.party_xref px  ON px.source_system = 'BC_BILLING_ACCOUNT' AND px.source_key = inv.billing_account_number
# MAGIC -- party names (silver.organisation; gold.dim_party is built after this table)
# MAGIC LEFT JOIN silver.organisation co  ON co.party_id  = cx.party_id
# MAGIC LEFT JOIN silver.organisation bo  ON bo.party_id  = bx.party_id
# MAGIC LEFT JOIN silver.organisation po  ON po.party_id  = px.party_id
# MAGIC LEFT JOIN silver.organisation pbo ON pbo.party_id = pbx.party_id

# COMMAND ----------

# DBTITLE 1,Fact checks against the build guide
# MAGIC %sql
# MAGIC SELECT 'fact rows' AS check, '1,000' AS guide, format_number(COUNT(*), 0) AS actual FROM gold.fact_policy_period
# MAGIC UNION ALL SELECT 'duplicate policy_period_id', '0', CAST(COUNT(*) - COUNT(DISTINCT policy_period_id) AS STRING) FROM gold.fact_policy_period
# MAGIC UNION ALL SELECT 'policies in force', '345', CAST(COUNT(DISTINCT CASE WHEN is_in_force THEN policy_number END) AS STRING) FROM gold.fact_policy_period
# MAGIC UNION ALL SELECT 'accounts in force', '295', CAST(COUNT(DISTINCT CASE WHEN is_in_force THEN account_number END) AS STRING) FROM gold.fact_policy_period
# MAGIC UNION ALL SELECT 'GWP 2025 (GBP m)', '16.18', CAST(ROUND(SUM(CASE WHEN uw_year = 2025 THEN written_premium END) / 1e6, 2) AS STRING) FROM gold.fact_policy_period
# MAGIC UNION ALL SELECT 'GWP 2026 (GBP m)', '14.97', CAST(ROUND(SUM(CASE WHEN uw_year = 2026 THEN written_premium END) / 1e6, 2) AS STRING) FROM gold.fact_policy_period
# MAGIC UNION ALL SELECT 'claims rolled into the fact', '646', CAST(SUM(claim_count) AS STRING) FROM gold.fact_policy_period
# MAGIC UNION ALL SELECT 'periods with no customer_party_key', '0', CAST(COUNT_IF(customer_party_key IS NULL) AS STRING) FROM gold.fact_policy_period
# MAGIC UNION ALL SELECT 'non-direct periods with no broker_party_key', '0',
# MAGIC   CAST(COUNT_IF(broker_party_key IS NULL AND producer_code <> direct_producer_code) AS STRING) FROM gold.fact_policy_period