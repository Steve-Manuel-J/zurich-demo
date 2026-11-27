# Databricks notebook source
# DBTITLE 1,About this folder
# MAGIC %md
# MAGIC # Zurich UK Commercial Insurance: Party Demo Build
# MAGIC
# MAGIC This folder builds the data for the Zurich **Party** demo, from raw source extracts to a Gold star schema, on Unity Catalog catalog `zurich_demo`. Scope is data preparation only.
# MAGIC
# MAGIC **The demo story:** every source system gives a different count of active UK commercial customers. Only the resolved Party in Gold gives one answer.
# MAGIC
# MAGIC | Source | Counts | Active UK customers |
# MAGIC | --- | --- | --- |
# MAGIC | Guidewire PolicyCenter | Accounts with a policy in force | 295 |
# MAGIC | Z Horizon (GB, ACTIVE) | Customer master records | 281 |
# MAGIC | Z Horizon (any country, ACTIVE) | Customer master records | 402 |
# MAGIC | Guidewire BillingCenter | Direct-bill payers invoiced in the last 12 months | 205 |
# MAGIC | **Gold, Party resolved** | **Companies with a policy in force** | **279 companies in 202 groups** |
# MAGIC
# MAGIC Spec: *Zurich_Demo_Data_Build_Guide.docx*. Source extract and guide are in the landing volume `/Volumes/zurich_demo/bronze/landing/2026-11-26/`. All data is synthetic.

# COMMAND ----------

# DBTITLE 1,Folder structure and run order
# MAGIC %md
# MAGIC ## Folder structure and run order
# MAGIC
# MAGIC | # | Folder | Notebook | What it does | Writes |
# MAGIC | --- | --- | --- | --- | --- |
# MAGIC | - | `00_Run_All` | `00_Run_All` | Runs steps 1 to 8 in order and stops at the first failure. **Start here.** | - |
# MAGIC | 1 | `00_Run_All` | `00_Setup_Config` | Shared settings (catalog, paths, as-of date, thresholds); creates schemas and the landing volume. Loaded by every notebook with `%run ../00_Run_All/00_Setup_Config` | Schemas `bronze`, `silver`, `gold`, `quarantine`; volume `bronze.landing` |
# MAGIC | 2 | `01_Bronze` | `01_Bronze_Ingestion` | Lands the 4 source extracts as-is, adding typed columns and audit columns | `bronze.gw_policy`, `gw_billing`, `gw_claim`, `zh_customer` |
# MAGIC | 3 | `02_Silver` | `01_Party_Matching` | Match rules R1 to R10 give every source record a `party_id`; possible links go to the BA review queue | `silver.party_xref`, `silver.ba_review_queue` |
# MAGIC | 4 | `02_Silver` | `02_Organisation_Contact` | One golden record per company and per person; derives parents and employers | `silver.organisation`, `silver.contact` |
# MAGIC | 5 | `03_Gold` | `01_Quarantine_Claim_No_Term` | Holds back claims with no bound policy term | `quarantine.claim_no_term` |
# MAGIC | 6 | `03_Gold` | `02_Fact_Policy_Period` | One row per policy period with premium, claims and billing measures | `gold.fact_policy_period` |
# MAGIC | 7 | `03_Gold` | `03_Dim_Party` | One row per company, used as customer, broker and payer | `gold.dim_party` |
# MAGIC | 8 | `04_Validation` | `01_Post_Load_Checks` | The guide's 8 post-load checks; **fails the run if any check fails** | `quarantine.post_load_checks` |
# MAGIC
# MAGIC A full run takes about 5 to 6 minutes on serverless compute.

# COMMAND ----------

# DBTITLE 1,Data flow
# MAGIC %md
# MAGIC ## Data flow
# MAGIC
# MAGIC ```
# MAGIC Guidewire PolicyCenter ─┐
# MAGIC Guidewire BillingCenter ─┤                ┌─ party_xref ─────────┐
# MAGIC Guidewire ClaimCenter ───┼─> BRONZE ─────>│  (R1-R10 + BA review) ├─> organisation ─┐
# MAGIC Z Horizon ───────────────┘  (as landed)   └──────────────────────┘   contact         │
# MAGIC                                                                                       v
# MAGIC                                             GOLD:  fact_policy_period  <──>  dim_party
# MAGIC                                             QUARANTINE: claim_no_term, post_load_checks
# MAGIC ```
# MAGIC
# MAGIC | Layer | Rule |
# MAGIC | --- | --- |
# MAGIC | Bronze | Landed as-is from each source system; only types and audit columns (`_ingested_at`, `_source_file`) added. Append-only. |
# MAGIC | Silver | The Party resolved: one `party_id` per real company or person across all systems. Match and merge, survivorship, standardised postcode, country and company number. |
# MAGIC | Gold | Star schema. Join through `party_xref` and the policy, never on names. |
# MAGIC | Quarantine | Records that fail a join or rule, and the post-load check history. |

# COMMAND ----------

# DBTITLE 1,Party matching rules
# MAGIC %md
# MAGIC ## Party matching rules (silver.party_xref)
# MAGIC
# MAGIC | Rule | Links | Outcome | Confidence |
# MAGIC | --- | --- | --- | --- |
# MAGIC | R1 | Same company number (cleaned) | Link; names differ -> BA review | 0.99 |
# MAGIC | R2 | Z Horizon `GW_ACCOUNT_NO` to the Guidewire account | Link if names agree; else BA review | 0.97 |
# MAGIC | R3 | Same FIRST or SAP ID | Link (Z Horizon duplicates) | 0.95 |
# MAGIC | R4 | Same cleaned name and postcode | Link | 0.90 |
# MAGIC | R5 | Same cleaned name, different postcode | BA review | 0.90 if accepted |
# MAGIC | R6 | One typo, a missing word or an abbreviation, same postcode | BA review | 0.90 if accepted |
# MAGIC | R7 | Payer name matches the insured it pays for | Link billing account | 0.85 |
# MAGIC | R8 | Producer code held in Z Horizon | Link producer to broker | 0.95 |
# MAGIC | R9 | Producer name without its office ("- Leeds", "(Leeds)") | Link other producer codes and agency payers to broker | 0.85 |
# MAGIC | R10 | Same person name + same employer, phone or e-mail user | Link duplicate contacts | 0.80 |
# MAGIC | - | No match: the record is its own party | New party | 1.00 |
# MAGIC
# MAGIC **Confidence score:** every `party_xref` row has `match_confidence` and `confidence_basis` from the rule that linked it (`MATCH_CONFIDENCE` in `00_Setup_Config`, change values there). A link made from an accepted BA suggestion gets 0.90, basis `BA accepted`. FIRST and SAP ID rows take the confidence of the Z Horizon record that holds the ID.
# MAGIC
# MAGIC **BA queue score and AI suggestion:** each suggestion in `silver.ba_review_queue` has `name_similarity` (1 - edit distance of the cleaned names / longer length), `postcode_match`, `company_no_match`, `match_confidence` = 0.5 name + 0.3 postcode + 0.2 company number, and `confidence_band` (HIGH >= 0.85, MEDIUM >= 0.65, LOW below). `ai_suggestion` (ACCEPT/REJECT) and `ai_reason` come from `ai_query` on a Databricks-hosted model (`AI_MODEL`) and are **advice only**: `ba_decision` still comes from the BA or the demo policy. The AI suggestion is kept for a `review_id` once made.
# MAGIC
# MAGIC **Human in the loop:** suggested links are written to `silver.ba_review_queue` with a `ba_decision` (ACCEPT or REJECT). Until a BA reviews them, a demo policy applies: accept R5/R6, reject R1/R2 (`decided_by = 'DEMO_BA_POLICY'`). To override, update `ba_decision` and `decided_by` in the table and re-run `00_Run_All`; BA decisions are kept on every re-run.

# COMMAND ----------

# DBTITLE 1,How to run and settings
# MAGIC %md
# MAGIC ## How to run
# MAGIC
# MAGIC 1. **First time only:** the catalog `zurich_demo` must exist. Create it in Catalog Explorer: `CREATE CATALOG` in SQL fails in this workspace (Default Storage).
# MAGIC 2. Put the source extract in the landing volume at the path set in `SOURCE_FILE` (see `00_Setup_Config`).
# MAGIC 3. Open `00_Run_All/00_Run_All` and **Run all**. The last cell shows the headline count and this run's check results.
# MAGIC
# MAGIC **Settings** (change in `00_Setup_Config` only):
# MAGIC
# MAGIC | Setting | Value | Used for |
# MAGIC | --- | --- | --- |
# MAGIC | `CATALOG` | `zurich_demo` | All tables |
# MAGIC | `SOURCE_FILE` | `/Volumes/zurich_demo/bronze/landing/2026-11-26/Zurich_Demo_Raw_Data.xlsx` | Bronze load |
# MAGIC | `AS_OF_DATE` | `2026-11-20` | In force, earned premium, overdue (use `current_date()` for live data) |
# MAGIC | `LARGE_LOSS_THRESHOLD` | 100,000 GBP | Large-loss counts |
# MAGIC | `DIRECT_PRODUCER_CODE` | `PRD-0001` | Direct business, no broker |
# MAGIC
# MAGIC The catalog is a job parameter named `catalog` (default `zurich_demo`), passed from `00_Run_All` to every step.
# MAGIC
# MAGIC The last three are also available to `%sql` cells as session variables `as_of_date`, `large_loss_threshold`, `direct_producer_code`.
# MAGIC
# MAGIC **Re-running is safe:** Bronze skips a source file already loaded; Silver and Gold are rebuilt in full; `party_id` is deterministic. Two runs at the same time are not safe, so schedule as a job with one run at a time. Loading the same data under a new file name would duplicate Bronze.

# COMMAND ----------

# DBTITLE 1,Bronze layer
# MAGIC %md
# MAGIC ## Bronze layer (`zurich_demo.bronze`): landed as-is
# MAGIC
# MAGIC Built by `01_Bronze/01_Bronze_Ingestion`. Source column names are kept and nothing is cleansed: duplicates, typos and blanks stay so Silver can resolve them.
# MAGIC
# MAGIC | Table | Source system | One row per | Grain (unique key) | Rows | Business keys | Dates (DATE) | Money (DECIMAL(18,2)) |
# MAGIC | --- | --- | --- | --- | --- | --- | --- | --- |
# MAGIC | `gw_policy` | Guidewire PolicyCenter | Policy period (term / transaction) | `PolicyPeriodID` | 1,000 | `PolicyNumber` (669) + `TermNumber`, `AccountNumber` (395), `ProducerCode` (54), `BasedOnPolicyPeriodID` (prior period) | `PeriodStart`, `PeriodEnd`, `CancellationDate` | `TotalPremium` |
# MAGIC | `gw_billing` | Guidewire BillingCenter | Invoice / instalment | `InvoiceID` | 1,000 | `InvoiceNumber`, `BillingAccountNumber` (266), `PolicyNumber` + `TermNumber`, `ProducerCode` | `InvoiceDate`, `DueDate`, `PaidDate` | `InvoiceAmount`, `AmountPaid` |
# MAGIC | `gw_claim` | Guidewire ClaimCenter | Claim | `ClaimID` / `ClaimNumber` | 1,000 | `PolicyNumber` + `PolicyEffectiveDate`, `InsuredAccountNumber` | `PolicyEffectiveDate`, `LossDate`, `ReportedDate`, `ClosedDate` | `TotalPaid`, `OutstandingReserve`, `RecoveryAmount` |
# MAGIC | `zh_customer` | Z Horizon | Customer master record: 554 `ORGANISATION`, 446 `PERSON` | `ZH_CUST_ID` | 1,000 | `GW_ACCOUNT_NO`, `GW_PRODUCER_CODE`, `FIRST_CLIENT_ID`, `SAP_BP_ID`, `PARENT_ZH_ID`, `EMPLOYER_ZH_ID`, `COMPANY_REG_NO` | none (`CREATED_TS`, `LAST_UPD_TS` are timestamps) | none |
# MAGIC
# MAGIC `gw_policy.PeriodStatus`: Bound 670, NotTaken 224, Declined 58, Quoted 48.
# MAGIC
# MAGIC **Typing rules** (the only change to the data):
# MAGIC
# MAGIC | Rule | Columns |
# MAGIC | --- | --- |
# MAGIC | IDs, codes and text stay STRING | every column not listed below |
# MAGIC | DATE (`to_date`) | the date columns above |
# MAGIC | DECIMAL(18,2), rounded to 2 dp (GBP) | the money columns above |
# MAGIC | INT | `TermNumber`, `InstallmentNumber` |
# MAGIC | BIGINT | `TotalSumInsured` |
# MAGIC | DECIMAL(5,2) | `CommissionPct` |
# MAGIC | Guard | non-null count of every column is compared before and after typing; the load fails if any value is lost |
# MAGIC
# MAGIC **Audit columns** on every table: `_ingested_at` (load timestamp) and `_source_file` (`<SOURCE_FILE>#<sheet>`, e.g. `.../Zurich_Demo_Raw_Data.xlsx#GW_POLICY`). Each table has 1 distinct `_source_file`.
# MAGIC
# MAGIC **Load rules**
# MAGIC * Source: one Excel workbook in the landing volume `zurich_demo.bronze.landing` at `/Volumes/zurich_demo/bronze/landing/2026-11-26/Zurich_Demo_Raw_Data.xlsx`, read with `read_files` (header row 1, one sheet range per table: `GW_POLICY!A1:AD1001`, `GW_BILLING!A1:U1001`, `GW_CLAIM!A1:Y1001`, `ZH_CUSTOMER!A1:AC1001`).
# MAGIC * Append-only (`mode("append")`).
# MAGIC * Skip: if the table already holds a row with the same `_source_file`, that sheet is not loaded again (status `SKIPPED (already loaded)`).

# COMMAND ----------

# DBTITLE 1,Silver layer
# MAGIC %md
# MAGIC ## Silver layer (`zurich_demo.silver`): Party resolved and cleansed
# MAGIC
# MAGIC Built by `02_Silver/01_Party_Matching` (Python) and `02_Silver/02_Organisation_Contact` (SQL). Rebuilt in full on every run, except BA decisions.
# MAGIC
# MAGIC | Table | Purpose | Grain (key) | Rows | Key columns |
# MAGIC | --- | --- | --- | --- | --- |
# MAGIC | `party_xref` | Maps every source key to its resolved party | `source_system` + `source_key` | 2,328 | `party_id`, `party_type`, `match_rule`, `match_confidence`, `confidence_basis` |
# MAGIC | `ba_review_queue` | Suggested links for BA review (human in the loop) | `review_id` | 26 | `rule`, `record_a_*` / `record_b_*`, `match_confidence`, `confidence_band`, `ai_suggestion`, `ba_decision`, `decided_by` |
# MAGIC | `organisation` | Golden record per company (customer, prospect, broker) | `party_id` | 536 | `party_role`, `legal_name`, `company_reg_no`, `postcode`, `country_code`, `parent_party_id`, `group_party_id` |
# MAGIC | `contact` | Golden record per person | `party_id` | 438 | `first_name`, `last_name`, `email`, `phone`, `employer_party_id` |
# MAGIC
# MAGIC **`party_xref` by source system:** ZH 1,000 keys (944 parties), GW_ACCOUNT 395 (370), GW_PRODUCER 53 (35; `PRD-0001` direct excluded), BC_BILLING_ACCOUNT 266 (266), FIRST 259, SAP 355. Parties: 536 organisations, 438 persons.
# MAGIC
# MAGIC **Standardisation**
# MAGIC
# MAGIC | Item | Rule |
# MAGIC | --- | --- |
# MAGIC | Cleaned name (matching) | Upper case; drop anything after `T/A`; punctuation -> space; drop LIMITED, LTD, PLC, LLP; ENG/ENGG -> ENGINEERING, SVCS -> SERVICES |
# MAGIC | Producer / payer name | Office removed first: trailing `(Leeds)` or ` - Leeds` |
# MAGIC | Company number | Spaces removed, upper case; valid only if 8 digits or SC/NI + 6 digits, else ignored |
# MAGIC | Postcode | Spaces removed, upper case, one space before the last 3 characters |
# MAGIC | Country | `GB`, `UK`, `UNITED KINGDOM` or blank -> `GB`; otherwise as given (all 536 organisations are `GB`) |
# MAGIC | Segment | Guidewire `CustomerSegment`, else Z Horizon `SEGMENT` mapped SME -> SME, MID -> Mid-market, LC -> Large corporate |
# MAGIC | Source records | One record per Guidewire account, producer code and billing account: latest values win (`UpdateTime`, `InvoiceDate`) |
# MAGIC | Names agree | Every word of the shorter cleaned name matches a word of the longer: equal, or both 5+ letters within edit distance 2 (a swap counts as 1), or an abbreviation (e.g. HLDGS -> HOLDINGS) |
# MAGIC
# MAGIC **Match rules**, run in this order: R1, R2, R3, R4, R8, R9, R7, R10, then R5/R6 suggestions, then accepted BA links. Union-find: each link merges two parties. Rows = `party_xref` records whose **first** link came from that rule.
# MAGIC
# MAGIC | Rule | Logic in the code | Rows |
# MAGIC | --- | --- | --- |
# MAGIC | R1 | Companies (ZH organisations + GW accounts) with the same valid company number; linked if names agree, else to BA | 509 |
# MAGIC | R2 | ZH `GW_ACCOUNT_NO` = GW `AccountNumber`; linked if names agree, else to BA | 164 |
# MAGIC | R3 | ZH records with the same `FIRST_CLIENT_ID` or `SAP_BP_ID` | 11 |
# MAGIC | R4 | Companies with the same cleaned name and postcode | 61 |
# MAGIC | R8 | ZH `GW_PRODUCER_CODE` = producer code -> broker | 68 |
# MAGIC | R9 | Producer codes not yet linked, and agency-bill payers -> the ZH broker whose name agrees, best word overlap, only if one broker wins | 41 |
# MAGIC | R7 | Billing account not yet linked: payer name agrees with `AccountName` or `PrimaryNamedInsured` of a policy it pays -> that account; else the one company with the same cleaned name | 263 |
# MAGIC | R10 | Persons with the same first + last name and the same employer party, phone (last 10 digits) or e-mail user | 16 |
# MAGIC | R5 | Suggestion: same cleaned name, different postcode | to BA |
# MAGIC | R6 | Suggestion: same postcode, names differ by one edit, one missing word, or names agree | to BA |
# MAGIC | BA review (R5) / (R6) | Links from accepted suggestions | 11 / 4 |
# MAGIC | No match | Record is its own party | 566 |
# MAGIC | ID held on Z Horizon record | FIRST (259) and SAP (355) IDs take the party of the ZH record that holds them | 614 |
# MAGIC
# MAGIC **BA review (human in the loop):** R1/R2 name conflicts and R5/R6 possible duplicates are written to `ba_review_queue` (`review_id` = SHA-1 of rule + both records, 16 chars). Until a BA decides, the demo policy sets `ba_decision` with `decided_by = 'DEMO_BA_POLICY'`: R1 and R2 REJECT, R5 and R6 ACCEPT. A row whose `decided_by` is anything else is kept on re-run. Only ACCEPT links are made. Now: R1 8 REJECT, R2 6 REJECT, R5 8 ACCEPT, R6 4 ACCEPT (all `DEMO_BA_POLICY`). Scores and `ai_suggestion` are advice only (see Party matching rules).
# MAGIC
# MAGIC **party_id (deterministic):** `PTY-` + first 10 hex characters (upper case) of the SHA-1 of the group's anchor, the smallest `SYSTEM|KEY` in the connected group. The same members give the same `party_id` on every run.
# MAGIC
# MAGIC **Survivorship (`organisation`)** - best Z Horizon record per party: has `SAP_BP_ID` first, then has `COMPANY_REG_NO`, then latest `LAST_UPD_TS`.
# MAGIC
# MAGIC | Attribute | Winner |
# MAGIC | --- | --- |
# MAGIC | `legal_name` | Best ZH `LEGAL_NAME`, else latest GW `AccountName` |
# MAGIC | `trading_name`, `fca_frn`, `addr_line1`, `town` | Best ZH record |
# MAGIC | `company_reg_no` | Valid ZH number (any of the party's ZH records), else valid GW number not held by another ZH record (490 of 536 filled) |
# MAGIC | `sic_code` | Latest GW `SICCode`, else ZH `SIC_CODE` |
# MAGIC | `segment` | GW, else ZH (mapped) |
# MAGIC | `postcode` | Best ZH `POSTCODE`, else latest GW `AccountPostcode` (standardised) |
# MAGIC | `party_role` | ZH role BROKER -> BROKER; a Bound GW term or ZH role CUSTOMER -> CUSTOMER; else PROSPECT (427 / 73 / 36 customers / prospects / brokers) |
# MAGIC
# MAGIC **Parent company:** `parent_party_id` = party of ZH `PARENT_ZH_ID` (`Z Horizon link`, 91); else the parent that linked members of the same `GROUP_NAME` point at (`group name`, 17); else the one member of the group whose name contains GROUP or HOLDINGS (`group name, parent by name`, 2). `group_party_id` = parent, else the company itself.
# MAGIC
# MAGIC **Contact (de-duplication and employer):** R10 merges duplicate person records: 446 ZH person records -> 438 contacts (8 merged). Best record per person: has `EMPLOYER_ZH_ID`, then has `JOB_TITLE`, then earliest `CREATED_TS`; e-mail lower-cased. `employer_party_id` = party of `EMPLOYER_ZH_ID` on any of the person's records (`Z Horizon link`, 422); else the organisation whose first name word equals the e-mail domain, if unique (`e-mail domain`, 8); 8 contacts have no employer.

# COMMAND ----------

# DBTITLE 1,Gold and quarantine layers
# MAGIC %md
# MAGIC ## Gold (`zurich_demo.gold`) and Quarantine (`zurich_demo.quarantine`) layers
# MAGIC
# MAGIC Built by `03_Gold/01_Quarantine_Claim_No_Term`, `02_Fact_Policy_Period`, `03_Dim_Party` and `04_Validation/01_Post_Load_Checks`. Rebuilt in full on every run; `post_load_checks` is appended.
# MAGIC
# MAGIC | Table | Grain (key) | Rows | Content |
# MAGIC | --- | --- | --- | --- |
# MAGIC | `gold.fact_policy_period` | Policy period, `policy_period_id` (all `gw_policy` rows, any status) | 1,000 | Premium, claims and billing measures; customer, broker, payer keys |
# MAGIC | `gold.dim_party` | Resolved organisation, `party_key` | 536 | Company attributes, group, active flag, main broker |
# MAGIC | `quarantine.claim_no_term` | Claim, `ClaimNumber` | 354 | All `gw_claim` columns + `quarantine_reason`, `_quarantined_at` |
# MAGIC | `quarantine.post_load_checks` | Check per run, `run_id` + `check` | 56 (7 runs x 8) | `check`, `rule`, `expected`, `actual`, `status`, `as_of_date`, `checked_at` |
# MAGIC
# MAGIC **Business settings** (`00_Setup_Config`, also SQL session variables): `as_of_date` = 2026-11-20, `large_loss_threshold` = 100,000 GBP, `direct_producer_code` = `PRD-0001`.
# MAGIC
# MAGIC **fact_policy_period rules**
# MAGIC
# MAGIC | Column(s) | Rule |
# MAGIC | --- | --- |
# MAGIC | `term_end` | `COALESCE(CancellationDate, PeriodEnd)` |
# MAGIC | `is_in_force` | `PeriodStatus = 'Bound'` and `period_start <= as_of_date < term_end` (345 rows) |
# MAGIC | `premium` | `TotalPremium`, any status |
# MAGIC | `written_premium` (GWP) | `TotalPremium` if Bound, else 0 (31.15m GBP in total) |
# MAGIC | `earned_premium` | Bound: `TotalPremium` x elapsed share of the term at `as_of_date`, limited to 0..1 (22.77m GBP) |
# MAGIC | `commission_amount`, `sum_insured`, `exposure_years` | Bound only: premium x `CommissionPct` / 100; `TotalSumInsured`; days from start to `LEAST(as_of_date, term_end)` / 365.25 |
# MAGIC | `uw_year` | `YEAR(PeriodStart)` |
# MAGIC | Claim measures | Claims joined to the **bound** term on `PolicyNumber` + `PolicyEffectiveDate = PeriodStart`. `net_incurred` = `TotalPaid + OutstandingReserve - RecoveryAmount`; `large_loss_count` / `large_loss_incurred` where net incurred >= `large_loss_threshold`; `open_claim_count` = status Open or Reopened; `outstanding_reserve`. 646 claims, 28 large losses |
# MAGIC | Billing measures | Invoices for the **bound** term on `PolicyNumber` + `TermNumber`: `billed_amount`, `paid_amount`; `overdue_amount` = `InvoiceAmount - AmountPaid` where status Overdue or PartPaid and `DueDate < as_of_date` (1,173,840.66 GBP); `is_agency_billed` if any invoice is AgencyBill (146); `billing_account_number` from the latest invoice |
# MAGIC | `customer_party_key` | `party_xref` `GW_ACCOUNT` = `AccountNumber` (never null; 370 customers) |
# MAGIC | `broker_party_key` | `party_xref` `GW_PRODUCER` = `ProducerCode`; null for direct business `PRD-0001` (36 periods) |
# MAGIC | `payer_party_key` | `party_xref` `BC_BILLING_ACCOUNT` = `billing_account_number`; null when the period is not bound (330) |
# MAGIC | `prior_broker_party_key` | Broker of the prior period (`BasedOnPolicyPeriodID`); 319 of the 711 periods with a prior |
# MAGIC
# MAGIC **dim_party rules:** every `silver.organisation` row; `party_key` = `party_id`; name, company number, FCA FRN, SIC, segment, town, postcode, country from `organisation`; `group_party_key` = `group_party_id` (426 groups); `group_name` = own, else the group parent's; `is_active_customer` = has an in-force fact row as customer (279); `main_broker_party_key` = broker with the largest in-force written premium for that customer, null when direct wins (269 set, 10 active customers direct).
# MAGIC
# MAGIC **Joining rule:** Gold joins only through `party_xref` (`source_system` + `source_key`) and policy keys, never on names.
# MAGIC
# MAGIC **Quarantine `claim_no_term`:** claims with no `gw_policy` row where `PolicyNumber` matches, `PeriodStart = PolicyEffectiveDate` and `PeriodStatus = 'Bound'`. Reason: *No bound gw_policy term for PolicyNumber + PolicyEffectiveDate*. All 354 have a 2024 policy effective date. They are not in the fact.
# MAGIC
# MAGIC **Post-load checks** (`04_Validation`; a FAIL stops the job, WARN does not):
# MAGIC
# MAGIC | # | Check | Validates (PASS when expected = actual) |
# MAGIC | --- | --- | --- |
# MAGIC | 1 | Rows reconcile | `fact_policy_period` rows = `gw_policy` rows |
# MAGIC | 2 | Premium reconciles | SUM(`written_premium`) = SUM(`TotalPremium`) of Bound `gw_policy` rows |
# MAGIC | 3 | Billing reconciles | SUM(`billed_amount`) = SUM(`InvoiceAmount`) in `gw_billing` |
# MAGIC | 4 | Claims reconcile | SUM(`claim_count`) + `claim_no_term` rows = `gw_claim` rows |
# MAGIC | 5 | Every source record mapped | Each ZH record, GW account, producer code (not `PRD-0001`) and billing account has exactly one `party_xref` row |
# MAGIC | 6 | Keys unique and resolving | Duplicate `party_id` in organisation + contact, plus fact customer/broker/payer keys missing from `dim_party` = 0 |
# MAGIC | 7 | BA review queue | Suggestions without an ACCEPT/REJECT decision = 0 |
# MAGIC | 8 | Quarantine | `claim_no_term` count; WARN if it differs from the last logged run |
# MAGIC
# MAGIC All 56 logged rows (7 runs) are PASS.

# COMMAND ----------

# DBTITLE 1,Data model and lineage
# MAGIC %md
# MAGIC ## Data model and lineage
# MAGIC
# MAGIC **Lineage (source column -> bronze -> silver -> gold)**
# MAGIC
# MAGIC | Item | Source column | Bronze | Silver | Gold |
# MAGIC | --- | --- | --- | --- | --- |
# MAGIC | Customer | PolicyCenter `AccountNumber` | `gw_policy.AccountNumber` | `party_xref` (`GW_ACCOUNT`) -> `organisation.party_id` | `fact.customer_party_key` -> `dim_party.party_key` |
# MAGIC | Broker | PolicyCenter `ProducerCode`; Z Horizon `GW_PRODUCER_CODE` | `gw_policy.ProducerCode`, `zh_customer.GW_PRODUCER_CODE` | `party_xref` (`GW_PRODUCER`) | `fact.broker_party_key`, `dim_party.main_broker_party_key` |
# MAGIC | Payer | BillingCenter `BillingAccountNumber` | `gw_billing.BillingAccountNumber` | `party_xref` (`BC_BILLING_ACCOUNT`) | `fact.payer_party_key` |
# MAGIC | Prior broker | PolicyCenter `BasedOnPolicyPeriodID` -> `ProducerCode` | `gw_policy` | `party_xref` (`GW_PRODUCER`) | `fact.prior_broker_party_key` |
# MAGIC | Company name | Z Horizon `LEGAL_NAME`; PolicyCenter `AccountName` | `zh_customer`, `gw_policy` | `organisation.legal_name` | `dim_party.party_name` |
# MAGIC | Company number | `COMPANY_REG_NO`; `AccountCompanyRegNo` | `zh_customer`, `gw_policy` | `organisation.company_reg_no` | `dim_party.company_reg_no` |
# MAGIC | Postcode / country | `POSTCODE`, `COUNTRY`; `AccountPostcode` | `zh_customer`, `gw_policy` | `organisation.postcode`, `country_code` | `dim_party.postcode`, `country_code` |
# MAGIC | Group | `PARENT_ZH_ID`, `GROUP_NAME` | `zh_customer` | `organisation.parent_party_id`, `group_party_id` | `dim_party.group_party_key`, `group_name` |
# MAGIC | Premium | `TotalPremium`, `CommissionPct`, `TotalSumInsured` | `gw_policy` | - | `fact.premium`, `written_premium`, `earned_premium`, `commission_amount`, `sum_insured` |
# MAGIC | Claims | `TotalPaid`, `OutstandingReserve`, `RecoveryAmount`, `ClaimStatus` | `gw_claim` | - | `fact` claim measures; unmatched -> `quarantine.claim_no_term` |
# MAGIC | Billing | `InvoiceAmount`, `AmountPaid`, `InvoiceStatus`, `DueDate` | `gw_billing` | - | `fact.billed_amount`, `paid_amount`, `overdue_amount` |
# MAGIC | Contact | `FIRST_NAME`, `LAST_NAME`, `EMAIL`, `PHONE`, `EMPLOYER_ZH_ID` | `zh_customer` (PERSON) | `contact` | - (stays in Silver) |
# MAGIC
# MAGIC **Gold star schema (ER diagram)**
# MAGIC
# MAGIC ```
# MAGIC                       +----------------------------------+
# MAGIC                       | gold.dim_party            (536)  |
# MAGIC                       | PK party_key                     |
# MAGIC                       | FK group_party_key       -> dim_party.party_key (self)
# MAGIC                       | FK main_broker_party_key -> dim_party.party_key (self)
# MAGIC                       +----------------------------------+
# MAGIC                         1 |           1 |           1 |
# MAGIC        customer (1..1)    |  broker (0..1)  payer (0..1)   (+ prior broker 0..1)
# MAGIC                      0..* |        0..* |        0..* |
# MAGIC                       +----------------------------------+
# MAGIC                       | gold.fact_policy_period (1,000)  |
# MAGIC                       | PK policy_period_id              |
# MAGIC                       | FK customer_party_key     -> dim_party   (never null)
# MAGIC                       | FK broker_party_key       -> dim_party   (null = direct PRD-0001)
# MAGIC                       | FK payer_party_key        -> dim_party   (null = not bound)
# MAGIC                       | FK prior_broker_party_key -> dim_party
# MAGIC                       |    prior_policy_period_id -> fact_policy_period
# MAGIC                       +----------------------------------+
# MAGIC
# MAGIC  silver.party_xref (PK source_system+source_key) *--1 silver.organisation / silver.contact (PK party_id)
# MAGIC  silver.organisation 1--1 gold.dim_party        silver.organisation 1--0..* silver.contact (employer_party_id)
# MAGIC  silver.organisation 1--0..* silver.organisation (parent_party_id)
# MAGIC ```
# MAGIC
# MAGIC **Join keys between layers**
# MAGIC
# MAGIC | From | To | Join |
# MAGIC | --- | --- | --- |
# MAGIC | `bronze.zh_customer` | `silver.party_xref` | `source_system = 'ZH'` and `source_key = ZH_CUST_ID` |
# MAGIC | `bronze.zh_customer` | `silver.party_xref` | `'FIRST'` / `'SAP'` and `source_key = FIRST_CLIENT_ID` / `SAP_BP_ID` |
# MAGIC | `bronze.gw_policy` | `silver.party_xref` | `'GW_ACCOUNT'` = `AccountNumber`; `'GW_PRODUCER'` = `ProducerCode` |
# MAGIC | `bronze.gw_billing` | `silver.party_xref` | `'BC_BILLING_ACCOUNT'` = `BillingAccountNumber` |
# MAGIC | `bronze.gw_claim` | `bronze.gw_policy` | `PolicyNumber` and `PolicyEffectiveDate = PeriodStart`, `PeriodStatus = 'Bound'` |
# MAGIC | `bronze.gw_billing` | `bronze.gw_policy` | `PolicyNumber` + `TermNumber` (bound term) |
# MAGIC | `bronze.gw_policy` | `bronze.gw_policy` | `BasedOnPolicyPeriodID = PolicyPeriodID` (prior period) |
# MAGIC | `silver.party_xref` | `silver.organisation` / `contact` | `party_id` |
# MAGIC | `silver.organisation` | `gold.dim_party` | `party_id = party_key` |
# MAGIC | `gold.fact_policy_period` | `gold.dim_party` | `customer_party_key` / `broker_party_key` / `payer_party_key` / `prior_broker_party_key` = `party_key` |
# MAGIC | `silver.contact` | `silver.organisation` / `gold.dim_party` | `employer_party_id` = `party_id` / `party_key` |

# COMMAND ----------

# DBTITLE 1,Data in each layer
# MAGIC %md
# MAGIC ## Data in each layer
# MAGIC
# MAGIC | Layer | Tables | Grain | Row count | Data quality state |
# MAGIC | --- | --- | --- | --- | --- |
# MAGIC | Bronze | `gw_policy`, `gw_billing`, `gw_claim`, `zh_customer` | Source record (policy period, invoice, claim, customer record) | 1,000 each (4,000) | Raw: as landed, typed only |
# MAGIC | Silver | `party_xref` | Source key | 2,328 | Resolved and cleansed |
# MAGIC | Silver | `ba_review_queue` | Suggested link | 26 | Resolved and cleansed (BA decision) |
# MAGIC | Silver | `organisation`, `contact` | Resolved company / person | 536 / 438 | Resolved and cleansed |
# MAGIC | Gold | `fact_policy_period`, `dim_party` | Policy period / organisation | 1,000 / 536 | Conformed star schema |
# MAGIC | Quarantine | `claim_no_term` | Claim | 354 | Rejected |
# MAGIC | Quarantine | `post_load_checks` | Check per run | 56 | Check history (7 runs x 8 checks) |

# COMMAND ----------

# DBTITLE 1,Verified results
# MAGIC %md
# MAGIC ## Verified results (2026-11-26, against the build guide)
# MAGIC
# MAGIC | Area | Figure | Actual | Guide |
# MAGIC | --- | --- | --- | --- |
# MAGIC | Bronze | Rows per source table | 1,000 | 1,000 |
# MAGIC | Silver | `party_xref` rows | 2,328 | 2,328 |
# MAGIC | Silver | Customers / prospects / brokers | 427 / 73 / 36 | 427 / 73 / 36 |
# MAGIC | Silver | Contacts (8 duplicates merged) | 438 | 438 |
# MAGIC | Gold | Fact rows / dim rows | 1,000 / 536 | 1,000 / 536 |
# MAGIC | Gold | Policies / accounts in force | 345 / 295 | 345 / 295 |
# MAGIC | Gold | GWP 2025 / 2026 | 16.18m / 14.97m GBP | 16.18m / 14.97m GBP |
# MAGIC | Gold | Claims matched / quarantined | 646 / 354 | 646 / 354 |
# MAGIC | Gold | **H1 active UK customers** | **279 companies / 202 groups** | **279 / 202** |
# MAGIC | Gold | H2 top brokers | Parvfield 44, Gravgate 36, Iskmoor 34 | 44 / 36 / 34 |
# MAGIC | Validation | Post-load checks | 8 / 8 PASS | Pass |
# MAGIC
# MAGIC **Known differences from the guide** (accepted: the final totals match):
# MAGIC * BA review queue: 26 suggestions (12 accepted, 14 rejected) vs 52 in the guide.
# MAGIC * R4 links 360 records vs 366.
# MAGIC * B9 company number filled in Silver: 91.4% vs 90.8% (3 companies).
# MAGIC
# MAGIC **Next steps:** schedule `00_Run_All` as a Lakeflow Job (one run at a time); deploy via Declarative Automation Bundle; lineage; Data Vault model (P2).