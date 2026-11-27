# Databricks notebook source
# DBTITLE 1,Post-load checks
# MAGIC %md
# MAGIC # Validation: checks after every load
# MAGIC
# MAGIC The build guide's section 6 checks, run after Gold. Each run is appended to `quarantine.post_load_checks` with a `run_id`. The notebook **fails if any check fails**, so a scheduled job stops before anyone uses a bad load.
# MAGIC
# MAGIC | Check | Rule | On the sample |
# MAGIC | --- | --- | --- |
# MAGIC | Rows reconcile | `fact_policy_period` rows = `bronze.gw_policy` rows | 1,000 = 1,000 |
# MAGIC | Premium reconciles | SUM(`written_premium`) = SUM(`TotalPremium`) of bound `gw_policy` rows | Pass |
# MAGIC | Billing reconciles | SUM(`billed_amount`) = SUM(`InvoiceAmount`) in `gw_billing` | Pass |
# MAGIC | Claims reconcile | SUM(`claim_count`) + quarantine rows = `gw_claim` rows | 646 + 354 = 1,000 |
# MAGIC | Every source record mapped | Each Z Horizon record, Guidewire account, producer code and billing account has exactly one `party_xref` row | Pass |
# MAGIC | Keys unique and resolving | `party_id` unique in organisation and contact; every customer, broker and payer key in the fact exists in `dim_party` | Pass |
# MAGIC | BA review queue | Suggested links still waiting for a decision | 0 open |
# MAGIC | Quarantine | Claims with no bound term; **WARN** when the count changes from the last run | 354 (2024 terms outside the extract) |
# MAGIC
# MAGIC **Status:** PASS, FAIL or WARN. WARN does not stop the job.

# COMMAND ----------

# DBTITLE 1,Load shared settings
# MAGIC %run ../00_Run_All/00_Setup_Config

# COMMAND ----------

# DBTITLE 1,Define the checks
# Each check: (name, rule, SQL returning one row with `expected` and `actual`). PASS when they are equal.
CHECKS = [
    ("Rows reconcile", "fact_policy_period rows = gw_policy rows", f"""
        SELECT (SELECT COUNT(*) FROM {BRONZE}.gw_policy) AS expected,
               (SELECT COUNT(*) FROM {GOLD}.fact_policy_period) AS actual"""),
    ("Premium reconciles", "SUM(written_premium) = SUM(TotalPremium) of bound gw_policy rows", f"""
        SELECT (SELECT SUM(TotalPremium) FROM {BRONZE}.gw_policy WHERE PeriodStatus = 'Bound') AS expected,
               (SELECT SUM(written_premium) FROM {GOLD}.fact_policy_period) AS actual"""),
    ("Billing reconciles", "SUM(billed_amount) = SUM(InvoiceAmount) in gw_billing", f"""
        SELECT (SELECT SUM(InvoiceAmount) FROM {BRONZE}.gw_billing) AS expected,
               (SELECT SUM(billed_amount) FROM {GOLD}.fact_policy_period) AS actual"""),
    ("Claims reconcile", "SUM(claim_count) + quarantine rows = gw_claim rows", f"""
        SELECT (SELECT COUNT(*) FROM {BRONZE}.gw_claim) AS expected,
               (SELECT SUM(claim_count) FROM {GOLD}.fact_policy_period)
             + (SELECT COUNT(*) FROM {QUARANTINE}.claim_no_term) AS actual"""),
    ("Every source record mapped", "Source keys without exactly one party_xref row = 0", f"""
        WITH src AS (
          SELECT 'ZH' AS sys, ZH_CUST_ID AS k FROM {BRONZE}.zh_customer
          UNION SELECT 'GW_ACCOUNT', AccountNumber FROM {BRONZE}.gw_policy
          UNION SELECT 'GW_PRODUCER', ProducerCode FROM {BRONZE}.gw_policy WHERE ProducerCode <> direct_producer_code
          UNION SELECT 'BC_BILLING_ACCOUNT', BillingAccountNumber FROM {BRONZE}.gw_billing),
        x AS (SELECT source_system, source_key, COUNT(*) AS n FROM {SILVER}.party_xref GROUP BY ALL)
        SELECT 0 AS expected, COUNT_IF(COALESCE(x.n, 0) <> 1) AS actual
        FROM src LEFT JOIN x ON x.source_system = src.sys AND x.source_key = src.k"""),
    ("Keys unique and resolving", "Duplicate party_id in organisation/contact + fact keys missing from dim_party = 0", f"""
        SELECT 0 AS expected,
          (SELECT COUNT(*) - COUNT(DISTINCT party_id) FROM {SILVER}.organisation)
        + (SELECT COUNT(*) - COUNT(DISTINCT party_id) FROM {SILVER}.contact)
        + (SELECT COUNT(*) FROM (SELECT customer_party_key AS k FROM {GOLD}.fact_policy_period
                                 UNION SELECT broker_party_key FROM {GOLD}.fact_policy_period
                                 UNION SELECT payer_party_key FROM {GOLD}.fact_policy_period) f
           LEFT ANTI JOIN {GOLD}.dim_party d ON d.party_key = f.k WHERE f.k IS NOT NULL) AS actual"""),
    ("BA review queue", "Suggested links waiting for a decision = 0", f"""
        SELECT 0 AS expected, COUNT_IF(COALESCE(ba_decision, '') NOT IN ('ACCEPT', 'REJECT')) AS actual
        FROM {SILVER}.ba_review_queue"""),
]
print(f"{len(CHECKS)} reconciliation checks + quarantine trend check")

# COMMAND ----------

# DBTITLE 1,Run the checks and the quarantine trend
import uuid
from decimal import Decimal
from pyspark.sql import functions as F

LOG = f"{QUARANTINE}.post_load_checks"
run_id = str(uuid.uuid4())[:8]
results = []

for name, rule, sql in CHECKS:
    r = spark.sql(sql).first()
    exp, act = r["expected"], r["actual"]
    status = "PASS" if exp is not None and act is not None and Decimal(str(exp)) == Decimal(str(act)) else "FAIL"
    results.append((name, rule, str(exp), str(act), status))

# Quarantine: WARN when the count changes from the last logged run (investigate, do not stop)
q_now = spark.table(f"{QUARANTINE}.claim_no_term").count()
q_prev = None
if spark.catalog.tableExists(LOG):
    prev = (spark.table(LOG).filter("check = 'Quarantine'").orderBy(F.col("checked_at").desc()).select("actual").first())
    q_prev = int(prev["actual"]) if prev else None
q_status = "PASS" if q_prev is None or q_prev == q_now else "WARN"
results.append(("Quarantine", "Claims with no bound term; WARN when the count changes from the last run",
                str(q_prev if q_prev is not None else q_now), str(q_now), q_status))

out = (spark.createDataFrame(results, "check string, rule string, expected string, actual string, status string")
       .withColumn("run_id", F.lit(run_id)).withColumn("as_of_date", F.lit(AS_OF_DATE).cast("date"))
       .withColumn("checked_at", F.current_timestamp()))
out.write.mode("append").saveAsTable(LOG)
spark.sql(f"COMMENT ON TABLE {LOG} IS 'Post-load check results (build guide section 6), one row per check per run. status = PASS, FAIL or WARN.'")

display(spark.table(LOG).filter(F.col("run_id") == run_id).select("check", "rule", "expected", "actual", "status"))

# COMMAND ----------

# DBTITLE 1,Context: BA review queue and quarantine
# MAGIC %sql
# MAGIC -- Guide: 52 BA suggestions raised, 0 open; 354 claims in quarantine
# MAGIC SELECT 'BA suggestions raised' AS item, COUNT(*) AS value FROM silver.ba_review_queue
# MAGIC UNION ALL SELECT 'BA suggestions accepted', COUNT_IF(ba_decision = 'ACCEPT') FROM silver.ba_review_queue
# MAGIC UNION ALL SELECT 'BA suggestions rejected', COUNT_IF(ba_decision = 'REJECT') FROM silver.ba_review_queue
# MAGIC UNION ALL SELECT 'claims in quarantine', COUNT(*) FROM quarantine.claim_no_term

# COMMAND ----------

# DBTITLE 1,Stop the job if any check failed
failed = [r[0] for r in results if r[4] == "FAIL"]
warned = [r[0] for r in results if r[4] == "WARN"]
if warned:
    print(f"WARN (investigate): {', '.join(warned)}")
if failed:
    raise Exception(f"Post-load checks FAILED (run {run_id}): {', '.join(failed)}. See {LOG}.")
print(f"All {len(results)} post-load checks passed (run {run_id}). Logged to {LOG}.")