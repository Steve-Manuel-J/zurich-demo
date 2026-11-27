# Databricks notebook source


# COMMAND ----------

# DBTITLE 1,Load shared settings
# MAGIC %run ../00_Run_All/00_Setup_Config

# COMMAND ----------

# DBTITLE 1,Use the demo catalog
spark.sql(f"USE CATALOG {CATALOG}")
assert spark.catalog.tableExists(f"{SILVER}.party_xref"), "Run 01_Party_Matching first"
print("Using catalog", spark.sql("SELECT current_catalog()").first()[0])

# COMMAND ----------

# DBTITLE 1,Build silver.organisation
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE silver.organisation
# MAGIC COMMENT 'Silver: one golden record per resolved company (customer, prospect or broker). Key: party_id. Built from party_xref, Z Horizon and Guidewire PolicyCenter.'
# MAGIC AS
# MAGIC WITH zh AS (                                   -- Z Horizon organisation records, best record first per party
# MAGIC   SELECT x.party_id, z.*,
# MAGIC          ROW_NUMBER() OVER (PARTITION BY x.party_id
# MAGIC                             ORDER BY CASE WHEN z.SAP_BP_ID IS NOT NULL THEN 0 ELSE 1 END,
# MAGIC                                      CASE WHEN z.COMPANY_REG_NO IS NOT NULL THEN 0 ELSE 1 END,
# MAGIC                                      z.LAST_UPD_TS DESC) AS rn
# MAGIC   FROM bronze.zh_customer z
# MAGIC   JOIN silver.party_xref x ON x.source_system = 'ZH' AND x.source_key = z.ZH_CUST_ID
# MAGIC   WHERE z.RECORD_TYPE = 'ORGANISATION'),
# MAGIC zh_all AS (                                    -- values held on any of the party's Z Horizon records
# MAGIC   SELECT party_id, MAX(UPPER(REPLACE(COMPANY_REG_NO, ' ', ''))) AS reg_no, MAX(GROUP_NAME) AS group_name,
# MAGIC          MAX(PARENT_ZH_ID) AS parent_zh_id, MAX(CASE WHEN CUST_ROLE = 'CUSTOMER' THEN 1 ELSE 0 END) AS zh_customer,
# MAGIC          COUNT(*) AS zh_records
# MAGIC   FROM zh GROUP BY party_id),
# MAGIC gw AS (                                        -- Guidewire account values, latest first
# MAGIC   SELECT x.party_id, max_by(p.AccountName, p.UpdateTime) AS gw_name,
# MAGIC          MAX(UPPER(REPLACE(p.AccountCompanyRegNo, ' ', ''))) AS gw_reg_no,
# MAGIC          max_by(p.AccountPostcode, p.UpdateTime) AS gw_postcode, max_by(p.SICCode, p.UpdateTime) AS gw_sic,
# MAGIC          max_by(p.CustomerSegment, p.UpdateTime) AS gw_segment,
# MAGIC          MAX(CASE WHEN p.PeriodStatus = 'Bound' THEN 1 ELSE 0 END) AS has_bound_term,
# MAGIC          COUNT(DISTINCT p.AccountNumber) AS gw_accounts
# MAGIC   FROM bronze.gw_policy p
# MAGIC   JOIN silver.party_xref x ON x.source_system = 'GW_ACCOUNT' AND x.source_key = p.AccountNumber
# MAGIC   GROUP BY x.party_id),
# MAGIC grp_parent AS (                                -- the parent that the linked subsidiaries of a group point at
# MAGIC   SELECT a.group_name, MAX(px.party_id) AS parent_party_id
# MAGIC   FROM zh_all a JOIN silver.party_xref px ON px.source_system = 'ZH' AND px.source_key = a.parent_zh_id
# MAGIC   WHERE a.group_name IS NOT NULL GROUP BY a.group_name),
# MAGIC grp_named AS (                                 -- else the one member whose own name says Group or Holdings
# MAGIC   SELECT a.group_name, MAX(a.party_id) AS parent_party_id
# MAGIC   FROM zh_all a JOIN zh m ON m.party_id = a.party_id AND m.rn = 1
# MAGIC   WHERE a.group_name IS NOT NULL AND UPPER(m.LEGAL_NAME) RLIKE ' (GROUP|HOLDINGS)( |$)'
# MAGIC   GROUP BY a.group_name HAVING COUNT(DISTINCT a.party_id) = 1),
# MAGIC base AS (
# MAGIC   SELECT p.party_id, m.CUST_ROLE AS zh_role, m.LEGAL_NAME, m.TRADING_NAME, m.FCA_FRN, m.SIC_CODE, m.SEGMENT,
# MAGIC          m.ADDR_LINE1, m.TOWN, COALESCE(m.POSTCODE, g.gw_postcode) AS raw_postcode, m.COUNTRY,
# MAGIC          a.reg_no AS zh_reg_no, a.group_name, a.zh_customer, COALESCE(a.zh_records, 0) AS zh_records,
# MAGIC          g.gw_name, g.gw_reg_no, g.gw_sic, g.gw_segment, g.has_bound_term, COALESCE(g.gw_accounts, 0) AS gw_accounts,
# MAGIC          COALESCE(px.party_id, CASE WHEN gp.parent_party_id <> p.party_id THEN gp.parent_party_id END,
# MAGIC                   CASE WHEN gn.parent_party_id <> p.party_id THEN gn.parent_party_id END) AS parent_party_id,
# MAGIC          CASE WHEN px.party_id IS NOT NULL THEN 'Z Horizon link'
# MAGIC               WHEN gp.parent_party_id <> p.party_id THEN 'group name'
# MAGIC               WHEN gn.parent_party_id <> p.party_id THEN 'group name, parent by name' END AS parent_source
# MAGIC   FROM (SELECT DISTINCT party_id FROM silver.party_xref WHERE party_type = 'ORGANISATION') p
# MAGIC   LEFT JOIN zh m ON m.party_id = p.party_id AND m.rn = 1
# MAGIC   LEFT JOIN zh_all a ON a.party_id = p.party_id
# MAGIC   LEFT JOIN gw g ON g.party_id = p.party_id
# MAGIC   LEFT JOIN silver.party_xref px ON px.source_system = 'ZH' AND px.source_key = a.parent_zh_id
# MAGIC   LEFT JOIN grp_parent gp ON gp.group_name = a.group_name
# MAGIC   LEFT JOIN grp_named gn ON gn.group_name = a.group_name),
# MAGIC org AS (                                       -- the golden record per company
# MAGIC SELECT b.party_id,
# MAGIC        CASE WHEN b.zh_role = 'BROKER' THEN 'BROKER'
# MAGIC             WHEN b.has_bound_term = 1 OR b.zh_customer = 1 THEN 'CUSTOMER' ELSE 'PROSPECT' END AS party_role,
# MAGIC        COALESCE(b.LEGAL_NAME, b.gw_name) AS legal_name,
# MAGIC        b.TRADING_NAME AS trading_name,
# MAGIC        CASE WHEN b.zh_reg_no RLIKE '^([0-9]{8}|SC[0-9]{6}|NI[0-9]{6})$' THEN b.zh_reg_no
# MAGIC             WHEN b.gw_reg_no RLIKE '^([0-9]{8}|SC[0-9]{6}|NI[0-9]{6})$'
# MAGIC                  AND b.gw_reg_no NOT IN (SELECT reg_no FROM zh_all WHERE reg_no IS NOT NULL) THEN b.gw_reg_no
# MAGIC        END AS company_reg_no,
# MAGIC        b.FCA_FRN AS fca_frn,
# MAGIC        COALESCE(b.gw_sic, b.SIC_CODE) AS sic_code,
# MAGIC        COALESCE(b.gw_segment, CASE b.SEGMENT WHEN 'SME' THEN 'SME' WHEN 'MID' THEN 'Mid-market'
# MAGIC                                              WHEN 'LC' THEN 'Large corporate' END) AS segment,
# MAGIC        b.ADDR_LINE1 AS addr_line1, b.TOWN AS town,
# MAGIC        CASE WHEN b.raw_postcode IS NOT NULL THEN
# MAGIC             CONCAT(LEFT(UPPER(REPLACE(b.raw_postcode, ' ', '')), LENGTH(REPLACE(b.raw_postcode, ' ', '')) - 3), ' ',
# MAGIC                    RIGHT(UPPER(REPLACE(b.raw_postcode, ' ', '')), 3)) END AS postcode,
# MAGIC        CASE WHEN UPPER(COALESCE(b.COUNTRY, 'GB')) IN ('GB', 'UK', 'UNITED KINGDOM') THEN 'GB' ELSE b.COUNTRY END AS country_code,
# MAGIC        b.parent_party_id, b.parent_source,
# MAGIC        COALESCE(b.parent_party_id, b.party_id) AS group_party_id,
# MAGIC        b.group_name, b.zh_records, b.gw_accounts
# MAGIC FROM base b)
# MAGIC SELECT o.party_id, o.party_role, o.legal_name, o.trading_name, o.company_reg_no, o.fca_frn, o.sic_code, o.segment,
# MAGIC        o.addr_line1, o.town, o.postcode, o.country_code,
# MAGIC        o.parent_party_id, par.legal_name AS parent_party_name, o.parent_source,
# MAGIC        o.group_party_id, grp.legal_name AS group_party_name,
# MAGIC        o.group_name, o.zh_records, o.gw_accounts
# MAGIC FROM org o
# MAGIC LEFT JOIN org par ON par.party_id = o.parent_party_id   -- name of the parent company
# MAGIC LEFT JOIN org grp ON grp.party_id = o.group_party_id    -- name of the top-of-group company

# COMMAND ----------

# DBTITLE 1,Build silver.contact
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE silver.contact
# MAGIC COMMENT 'Silver: one golden record per resolved person (Z Horizon contacts, duplicates merged by R10). Key: party_id. employer_party_id points at silver.organisation.'
# MAGIC AS
# MAGIC WITH p AS (                                    -- Z Horizon person records, best record first per person
# MAGIC   SELECT x.party_id, z.*,
# MAGIC          ROW_NUMBER() OVER (PARTITION BY x.party_id
# MAGIC                             ORDER BY CASE WHEN z.EMPLOYER_ZH_ID IS NOT NULL THEN 0 ELSE 1 END,
# MAGIC                                      CASE WHEN z.JOB_TITLE IS NOT NULL THEN 0 ELSE 1 END, z.CREATED_TS) AS rn
# MAGIC   FROM bronze.zh_customer z
# MAGIC   JOIN silver.party_xref x ON x.source_system = 'ZH' AND x.source_key = z.ZH_CUST_ID
# MAGIC   WHERE z.RECORD_TYPE = 'PERSON'),
# MAGIC emp AS (                                       -- employer named on any record, resolved to its party
# MAGIC   SELECT p.party_id, MAX(ex.party_id) AS employer_party_id
# MAGIC   FROM p JOIN silver.party_xref ex ON ex.source_system = 'ZH' AND ex.source_key = p.EMPLOYER_ZH_ID
# MAGIC   GROUP BY p.party_id),
# MAGIC dom AS (                                       -- organisations by e-mail domain, only where the domain is unique
# MAGIC   SELECT LOWER(regexp_extract(legal_name, '^([A-Za-z]+)', 1)) AS domain, MAX(party_id) AS party_id
# MAGIC   FROM silver.organisation GROUP BY 1 HAVING COUNT(*) = 1),
# MAGIC n AS (SELECT party_id, COUNT(*) AS zh_records FROM p GROUP BY party_id)
# MAGIC SELECT p.party_id, concat_ws(' ', p.FIRST_NAME, p.LAST_NAME) AS party_name, p.FIRST_NAME AS first_name, p.LAST_NAME AS last_name, p.JOB_TITLE AS job_title,
# MAGIC        LOWER(p.EMAIL) AS email, p.PHONE AS phone,
# MAGIC        COALESCE(e.employer_party_id, d.party_id) AS employer_party_id, eo.legal_name AS employer_party_name,
# MAGIC        CASE WHEN e.employer_party_id IS NOT NULL THEN 'Z Horizon link'
# MAGIC             WHEN d.party_id IS NOT NULL THEN 'e-mail domain' END AS employer_source,
# MAGIC        n.zh_records
# MAGIC FROM p
# MAGIC JOIN n ON n.party_id = p.party_id
# MAGIC LEFT JOIN emp e ON e.party_id = p.party_id
# MAGIC LEFT JOIN dom d ON d.domain = regexp_extract(LOWER(p.EMAIL), '@([a-z]+)[.]', 1)
# MAGIC LEFT JOIN silver.organisation eo ON eo.party_id = COALESCE(e.employer_party_id, d.party_id)   -- employer name
# MAGIC WHERE p.rn = 1

# COMMAND ----------

# DBTITLE 1,Add party_name to silver.party_xref
# 01_Party_Matching rewrites party_xref (overwriteSchema) on every run, so the name column is added back here.
# Safe to re-run: the column is only added when missing, and the MERGE just overwrites party_name.
if "party_name" not in spark.table(f"{SILVER}.party_xref").columns:
    spark.sql(f"ALTER TABLE {SILVER}.party_xref ADD COLUMN party_name STRING AFTER party_id")

spark.sql(f"""
MERGE INTO {SILVER}.party_xref x
USING (SELECT party_id, legal_name AS party_name FROM {SILVER}.organisation
       UNION ALL
       SELECT party_id, concat_ws(' ', first_name, last_name) FROM {SILVER}.contact) n
ON x.party_id = n.party_id
WHEN MATCHED THEN UPDATE SET x.party_name = n.party_name
""")

display(spark.sql(f"""SELECT COUNT(*) AS xref_rows, COUNT_IF(party_name IS NULL) AS rows_without_name
                      FROM {SILVER}.party_xref"""))

# COMMAND ----------

# DBTITLE 1,Silver checks against the build guide
# MAGIC %sql
# MAGIC SELECT 'organisation rows' AS check, '536' AS guide, CAST(COUNT(*) AS STRING) AS actual FROM silver.organisation
# MAGIC UNION ALL SELECT 'duplicate organisation party_id', '0', CAST(COUNT(*) - COUNT(DISTINCT party_id) AS STRING) FROM silver.organisation
# MAGIC UNION ALL SELECT 'customers / prospects / brokers', '427 / 73 / 36',
# MAGIC   CONCAT(COUNT_IF(party_role = 'CUSTOMER'), ' / ', COUNT_IF(party_role = 'PROSPECT'), ' / ', COUNT_IF(party_role = 'BROKER')) FROM silver.organisation
# MAGIC UNION ALL SELECT 'B9 company number filled (silver)', '90.8%',
# MAGIC   CONCAT(ROUND(100 * AVG(CASE WHEN company_reg_no IS NOT NULL THEN 1 ELSE 0 END), 1), '%') FROM silver.organisation
# MAGIC UNION ALL SELECT 'B10 parents derived (not a Z Horizon link)', '19', CAST(COUNT_IF(parent_source LIKE 'group name%') AS STRING) FROM silver.organisation
# MAGIC UNION ALL SELECT 'contact rows', '438', CAST(COUNT(*) AS STRING) FROM silver.contact
# MAGIC UNION ALL SELECT 'duplicate contact party_id', '0', CAST(COUNT(*) - COUNT(DISTINCT party_id) AS STRING) FROM silver.contact
# MAGIC UNION ALL SELECT 'B10 contacts with no employer (silver)', '8', CAST(COUNT_IF(employer_party_id IS NULL) AS STRING) FROM silver.contact
# MAGIC UNION ALL SELECT 'B12 duplicate person records merged', '8', CAST(SUM(zh_records) - COUNT(*) AS STRING) FROM silver.contact